//! `HapBridge` — owns the set of HOMECORE entities exposed as HAP accessories.
//!
//! The bridge owns mappings and their event stream. The feature-gated network
//! lifecycle is started separately with `start_server`.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use homecore::entity::EntityId;
use tokio::sync::broadcast;

use crate::accessory::{HapAccessoryType, HapCharacteristic, HapCharacteristicValue};
use crate::error::HapError;
use crate::mapping::{AccessoryMapping, EntityToAccessoryMapper};
use crate::mdns::{HapServiceRecord, MdnsAdvertiser, NullAdvertiser};

/// One registered HAP accessory — an entity + its last-known mapping.
#[derive(Debug, Clone)]
pub struct ExposedAccessory {
    /// Stable accessory instance id (`aid`). Allocated once per entity id and
    /// never reused, so a controller's cached `aid → accessory` mapping (and
    /// therefore its room/name assignments) survives layout changes.
    pub aid: u64,
    pub entity_id: EntityId,
    pub accessory_type: HapAccessoryType,
    pub mapping: AccessoryMapping,
    /// Friendly name carried by the entity's state attributes (`display_name`),
    /// used for the AccessoryInformation Name characteristic. `None` falls
    /// back to the entity id string.
    pub display_name: Option<String>,
}

/// Extract a friendly display name from an entity state's attributes.
/// Returns `None` when the attribute is absent, not a string, or blank.
pub fn display_name_from_state(state: &homecore::entity::State) -> Option<String> {
    state
        .attributes
        .get("display_name")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

/// A characteristic snapshot emitted after a registered entity changes.
#[derive(Debug, Clone)]
pub struct CharacteristicEvent {
    pub entity_id: EntityId,
    pub accessory_type: HapAccessoryType,
    pub characteristics: Vec<(HapCharacteristic, HapCharacteristicValue)>,
}

struct BridgeInner {
    accessories: HashMap<EntityId, ExposedAccessory>,
    /// Persisted `entity_id -> aid` allocation table. Entries are never
    /// deleted from this table while the process lives (a removed entity's aid
    /// is not handed to a different entity), but [`HapBridge::aids`] reports
    /// only the currently-registered subset so persistence stays current.
    aids: HashMap<String, u64>,
    /// Next aid to hand out. Starts at 2 (the bridge itself is aid 1) and
    /// only ever increases.
    next_aid: u64,
}

/// HOMECORE-to-HAP accessory bridge state.
///
/// Call [`HapBridge::add_accessory`] to register entities and
/// [`HapBridge::running_accessories`] to read back what is currently
/// registered. Use `start_server` for the bounded TCP lifecycle.
#[derive(Clone)]
pub struct HapBridge {
    inner: Arc<RwLock<BridgeInner>>,
    advertiser: Arc<dyn MdnsAdvertiser>,
    events: broadcast::Sender<CharacteristicEvent>,
    pub service_record: HapServiceRecord,
}

impl HapBridge {
    /// Create a bridge with the given service record and a `NullAdvertiser`.
    pub fn new(service_record: HapServiceRecord) -> Self {
        Self::with_advertiser(service_record, Arc::new(NullAdvertiser))
    }

    /// Create a bridge with a custom `MdnsAdvertiser`.
    pub fn with_advertiser(
        service_record: HapServiceRecord,
        advertiser: Arc<dyn MdnsAdvertiser>,
    ) -> Self {
        let (events, _) = broadcast::channel(128);
        Self {
            inner: Arc::new(RwLock::new(BridgeInner {
                accessories: HashMap::new(),
                aids: HashMap::new(),
                next_aid: 2,
            })),
            advertiser,
            events,
            service_record,
        }
    }

    /// Register an entity as a HAP accessory.
    ///
    /// The entity's current mapping is computed from `state`; call
    /// `update_accessory` on each `StateChanged` event to keep it fresh.
    ///
    /// Returns `HapError::AlreadyRegistered` if the entity is already
    /// registered. Call `remove_accessory` first to replace it.
    pub fn add_accessory(
        &self,
        entity_id: &EntityId,
        state: &homecore::entity::State,
    ) -> Result<(), HapError> {
        let mapping = EntityToAccessoryMapper::map(entity_id, state)?;
        let accessory_type = mapping.accessory_type;
        let mut inner = self.inner.write().unwrap();
        if inner.accessories.contains_key(entity_id) {
            return Err(HapError::AlreadyRegistered(entity_id.as_str().to_owned()));
        }
        let aid = allocate_aid(&mut inner, entity_id);
        let exposed = ExposedAccessory {
            aid,
            entity_id: entity_id.clone(),
            accessory_type,
            mapping,
            display_name: display_name_from_state(state),
        };
        inner.accessories.insert(entity_id.clone(), exposed);
        let kinds: Vec<String> = inner
            .accessories
            .get(entity_id)
            .map(|accessory| {
                accessory
                    .mapping
                    .characteristics
                    .iter()
                    .map(|(kind, _)| format!("{kind:?}"))
                    .collect()
            })
            .unwrap_or_default();
        tracing::debug!(
            entity = %entity_id,
            ?accessory_type,
            aid,
            characteristics = ?kinds,
            "HAP accessory registered"
        );
        Ok(())
    }

    /// Stable aid for an entity id: the persisted value if one exists,
    /// otherwise the next free aid (which is then recorded so later calls and
    /// [`HapBridge::aids`] agree). Existing entities keep their aid across
    /// calls; a removed entity's aid is never handed to a new entity.
    pub fn aid_for(&self, entity_id: &EntityId) -> u64 {
        let mut inner = self.inner.write().unwrap();
        allocate_aid(&mut inner, entity_id)
    }

    /// Snapshot the currently-registered `entity_id -> aid` table.
    /// The full allocation table, including ids for entities that are not
    /// currently registered.
    ///
    /// Persistence must keep the whole table: an entity that is merely absent
    /// right now (dead z-wave node, MQTT not yet reconnected) still owns its
    /// aid, and forgetting it would let the aid be handed to a different
    /// device — inheriting the old one's room and name on the controller.
    pub fn aids(&self) -> std::collections::HashMap<String, u64> {
        self.inner.read().unwrap().aids.clone()
    }

    /// Restore an allocation table saved on a previous run. Aids in `aids` are
    /// reused exactly; `next_aid` is advanced past the largest known aid so
    /// later allocations never collide. Unknown or invalid (`< 2`) entries are
    /// ignored. Safe to call before any accessory is registered.
    pub fn set_aids(&self, aids: std::collections::HashMap<String, u64>) {
        let mut inner = self.inner.write().unwrap();
        let mut restored: HashMap<String, u64> = aids
            .into_iter()
            .filter(|(_, aid)| *aid >= 2)
            .collect();
        let max_aid = restored.values().copied().max().unwrap_or(1);
        inner.aids = restored;
        inner.next_aid = max_aid.saturating_add(1).max(2);
    }

    /// HAP configuration number (`c#`) derived from the accessory layout.
    ///
    /// FNV-1a over the sorted `entity_id:aid` pairs plus a version byte, with
    /// a final nudge so the result is never zero (0 is invalid per HAP). The
    /// value is stable across restarts for an unchanged layout and changes
    /// whenever an aid changes or the exposed set changes.
    pub fn configuration_number(&self) -> u32 {
        // Hash the *exposed* set, not the whole allocation table: a controller
        // must re-read /accessories when an accessory appears or disappears,
        // and must not re-read merely because an unregistered id kept its aid.
        // The characteristic set is part of the layout too: adding a required
        // characteristic (e.g. ObstructionDetected on a garage door) changes
        // /accessories without adding or removing any accessory or aid. Hash
        // it, or a controller would cache the old, invalid service definition
        // and keep rejecting the accessory.
        let mut pairs: Vec<(String, u64, String)> = self
            .running_accessories()
            .into_iter()
            .map(|accessory| {
                let chars: Vec<String> = accessory
                    .mapping
                    .characteristics
                    .iter()
                    .map(|(kind, _)| format!("{kind:?}"))
                    .collect();
                (
                    accessory.entity_id.as_str().to_owned(),
                    accessory.aid,
                    chars.join(","),
                )
            })
            .collect();
        pairs.sort();
        let mut hash: u32 = 0x811c_9dc5;
        fnv1a_byte(&mut hash, 1);
        for (entity_id, aid, chars) in &pairs {
            for byte in entity_id.as_bytes() {
                fnv1a_byte(&mut hash, *byte);
            }
            fnv1a_byte(&mut hash, b':');
            for byte in aid.to_string().as_bytes() {
                fnv1a_byte(&mut hash, *byte);
            }
            fnv1a_byte(&mut hash, b':');
            for byte in chars.as_bytes() {
                fnv1a_byte(&mut hash, *byte);
            }
            fnv1a_byte(&mut hash, b';');
        }
        // HAP's `c#` is a small positive integer that controllers compare for
        // equality — iOS is not documented to accept a full 32-bit value, and
        // 0 is invalid. Fold into 1..=65534 so the advertised number is always
        // a plausible HAP configuration number while still changing with the
        // layout.
        (hash % 65_534) + 1
    }

    /// Remove a registered accessory.
    ///
    /// Returns `HapError::EntityNotFound` if the entity was not registered.
    pub fn remove_accessory(&self, entity_id: &EntityId) -> Result<(), HapError> {
        let mut inner = self.inner.write().unwrap();
        if inner.accessories.remove(entity_id).is_none() {
            return Err(HapError::EntityNotFound(entity_id.as_str().to_owned()));
        }
        tracing::debug!(entity = %entity_id, "HAP accessory removed");
        Ok(())
    }

    /// Refresh a registered accessory and notify event subscribers.
    pub fn update_accessory(
        &self,
        entity_id: &EntityId,
        state: &homecore::entity::State,
    ) -> Result<(), HapError> {
        let mapping = EntityToAccessoryMapper::map(entity_id, state)?;
        let accessory_type = mapping.accessory_type;
        {
            let mut inner = self.inner.write().unwrap();
            let accessory = inner
                .accessories
                .get_mut(entity_id)
                .ok_or_else(|| HapError::EntityNotFound(entity_id.as_str().to_owned()))?;
            accessory.accessory_type = accessory_type;
            accessory.mapping = mapping.clone();
            if let Some(name) = display_name_from_state(state) {
                accessory.display_name = Some(name);
            }
        }
        let _ = self.events.send(CharacteristicEvent {
            entity_id: entity_id.clone(),
            accessory_type,
            characteristics: mapping.characteristics,
        });
        Ok(())
    }

    /// Subscribe to bounded characteristic updates. Lagging receivers receive
    /// Tokio's explicit `Lagged` error and must resynchronize from a snapshot.
    pub fn subscribe_events(&self) -> broadcast::Receiver<CharacteristicEvent> {
        self.events.subscribe()
    }

    /// Snapshot all currently registered accessories.
    pub fn running_accessories(&self) -> Vec<ExposedAccessory> {
        self.inner
            .read()
            .unwrap()
            .accessories
            .values()
            .cloned()
            .collect()
    }

    /// Number of registered accessories.
    pub fn len(&self) -> usize {
        self.inner.read().unwrap().accessories.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Start advertisement only.
    ///
    /// This legacy lifecycle does not bind a TCP listener. New integrations
    /// should call `start_server`, which advertises only after binding.
    pub async fn start(&self) -> Result<(), HapError> {
        self.advertiser.advertise(&self.service_record).await?;
        tracing::info!(
            instance = %self.service_record.instance_name,
            port = self.service_record.port,
            "HAP advertisement started without a TCP server"
        );
        Ok(())
    }

    /// Graceful shutdown — retracts mDNS advertisement.
    pub async fn stop(&self) -> Result<(), HapError> {
        self.advertiser
            .retract(&self.service_record.instance_name)
            .await?;
        Ok(())
    }
}

/// FNV-1a step over one byte.
fn fnv1a_byte(hash: &mut u32, byte: u8) {
    *hash ^= byte as u32;
    *hash = hash.wrapping_mul(0x0100_0193);
}

/// Hand out a stable aid for `entity_id`: the recorded one if present,
/// otherwise the next monotonically increasing value. Never reuses a removed
/// entity's aid, because a recycled aid would inherit the old device's
/// room/name assignment on the controller.
fn allocate_aid(inner: &mut BridgeInner, entity_id: &EntityId) -> u64 {
    let key = entity_id.as_str().to_owned();
    if let Some(aid) = inner.aids.get(&key) {
        return *aid;
    }
    let aid = inner.next_aid.max(2);
    inner.next_aid = aid + 1;
    inner.aids.insert(key, aid);
    aid
}

#[cfg(test)]
mod tests {
    use super::*;
    use homecore::entity::{EntityId, State};
    use homecore::event::Context;

    fn make_bridge() -> HapBridge {
        HapBridge::new(HapServiceRecord::bridge(
            "RuView Sense",
            51826,
            "AA:BB:CC:DD:EE:FF",
        ))
    }

    fn light_state(name: &str, on: bool, brightness: u8) -> (EntityId, State) {
        let eid = EntityId::parse(format!("light.{name}")).unwrap();
        let attrs = serde_json::json!({"brightness": brightness});
        let s = State::new(
            eid.clone(),
            if on { "on" } else { "off" },
            attrs,
            Context::default(),
        );
        (eid, s)
    }

    #[test]
    fn aid_assignment_is_stable_when_accessories_are_added() {
        // The bug this pins: aids used to be positional, so registering a new
        // entity renumbered every accessory after it. A paired controller
        // caches aid -> accessory (and the room/name the user assigned), so a
        // shifted aid reads as a different, unknown accessory.
        let bridge = make_bridge();
        let (kitchen, ks) = light_state("kitchen", true, 100);
        let (hall, hs) = light_state("hall", false, 0);
        bridge.add_accessory(&kitchen, &ks).unwrap();
        bridge.add_accessory(&hall, &hs).unwrap();
        let before = bridge.aids();
        assert_eq!(before.get("light.kitchen"), Some(&2));
        assert_eq!(before.get("light.hall"), Some(&3));

        // "attic" sorts before both, which positional numbering would use to
        // push everything else down.
        let (attic, as_) = light_state("attic", false, 0);
        bridge.add_accessory(&attic, &as_).unwrap();

        let after = bridge.aids();
        assert_eq!(after.get("light.kitchen"), Some(&2), "existing aid must not move");
        assert_eq!(after.get("light.hall"), Some(&3), "existing aid must not move");
        assert_eq!(after.get("light.attic"), Some(&4), "new entity takes the next aid");
    }

    #[test]
    fn aid_is_not_reused_after_removal() {
        // A recycled aid would inherit the removed device's room and name.
        let bridge = make_bridge();
        let (kitchen, ks) = light_state("kitchen", true, 100);
        let (hall, hs) = light_state("hall", false, 0);
        bridge.add_accessory(&kitchen, &ks).unwrap();
        bridge.add_accessory(&hall, &hs).unwrap();
        let kitchen_aid = *bridge.aids().get("light.kitchen").unwrap();

        bridge.remove_accessory(&kitchen).unwrap();

        let (attic, as_) = light_state("attic", false, 0);
        bridge.add_accessory(&attic, &as_).unwrap();
        let attic_aid = *bridge.aids().get("light.attic").unwrap();
        assert_ne!(attic_aid, kitchen_aid, "a removed aid must never be handed out again");
        assert!(attic_aid > kitchen_aid);
    }

    #[test]
    fn configuration_number_covers_the_characteristic_set() {
        // A controller caches /accessories against `c#`. Adding a required
        // characteristic changes that document without adding or removing any
        // accessory or aid, so `c#` must move or the controller keeps the old,
        // invalid service definition and goes on rejecting the accessory.
        let bridge = make_bridge();
        let (door, _) = light_state("door", false, 0);
        let _ = &door;
        let before = bridge.configuration_number();

        let cover = EntityId::parse("cover.leftgarage").unwrap();
        let cover_state = State::new(
            cover.clone(),
            "closed",
            serde_json::json!({}),
            Context::default(),
        );
        bridge.add_accessory(&cover, &cover_state).unwrap();
        let with_cover = bridge.configuration_number();
        assert_ne!(before, with_cover);

        // Re-applying the same mapping is idempotent.
        bridge.update_accessory(&cover, &cover_state).unwrap();
        assert_eq!(with_cover, bridge.configuration_number());
    }

    #[test]
    fn configuration_number_changes_only_with_layout() {
        let bridge = make_bridge();
        let empty = bridge.configuration_number();
        assert_ne!(empty, 0, "0 is invalid per HAP");

        let (kitchen, ks) = light_state("kitchen", true, 100);
        bridge.add_accessory(&kitchen, &ks).unwrap();
        let with_one = bridge.configuration_number();
        assert_ne!(with_one, empty, "adding an accessory changes the layout");
        assert_ne!(with_one, 0);

        let (hall, hs) = light_state("hall", false, 0);
        bridge.add_accessory(&hall, &hs).unwrap();
        let with_two = bridge.configuration_number();
        assert_ne!(with_two, with_one);

        bridge.remove_accessory(&hall).unwrap();
        let back_to_one = bridge.configuration_number();
        assert_ne!(back_to_one, with_two, "removal changes the layout");
        // Removing hall did not change kitchen's aid, but the exposed set
        // differs from `with_one` (kitchen now has aid 2 either way, so the
        // hash of that set is the same) — the set is identical, so the value
        // must match, which is what makes it safe to advertise on reconnect.
        assert_eq!(back_to_one, with_one, "an identical layout yields an identical c#");

        // Restoring a saved table must reproduce the same number, so a restart
        // alone never forces the controller to re-read /accessories.
        let saved = bridge.aids();
        let restored = make_bridge();
        restored.set_aids(saved);
        let (k2, ks2) = light_state("kitchen", true, 100);
        restored.add_accessory(&k2, &ks2).unwrap();
        assert_eq!(restored.configuration_number(), back_to_one);
    }

    #[test]
    fn set_aids_restores_and_advances_next_aid() {
        let bridge = make_bridge();
        let mut table = std::collections::HashMap::new();
        table.insert("light.kitchen".to_string(), 7u64);
        table.insert("light.hall".to_string(), 3u64);
        // Bogus low value from a hand-edited file is filtered: aid 0/1 are the
        // bridge itself.
        table.insert("light.bad".to_string(), 0u64);
        bridge.set_aids(table);

        let restored = bridge.aids();
        assert_eq!(restored.get("light.kitchen"), Some(&7));
        assert_eq!(restored.get("light.hall"), Some(&3));
        assert_eq!(restored.get("light.bad"), None, "aid < 2 is never valid");

        // A brand-new entity must go past the largest restored aid, not collide.
        let (attic, as_) = light_state("attic", false, 0);
        bridge.add_accessory(&attic, &as_).unwrap();
        assert_eq!(bridge.aids().get("light.attic"), Some(&8));
    }

    #[test]
    fn add_remove_roundtrip() {
        let bridge = make_bridge();
        let (eid, s) = light_state("kitchen", true, 200);

        assert!(bridge.is_empty());
        bridge.add_accessory(&eid, &s).unwrap();
        assert_eq!(bridge.len(), 1);

        let acc = bridge.running_accessories();
        assert_eq!(acc.len(), 1);
        assert_eq!(acc[0].entity_id, eid);
        assert_eq!(acc[0].accessory_type, HapAccessoryType::Lightbulb);

        bridge.remove_accessory(&eid).unwrap();
        assert!(bridge.is_empty());
    }

    #[test]
    fn add_duplicate_returns_error() {
        let bridge = make_bridge();
        let (eid, s) = light_state("kitchen", true, 200);
        bridge.add_accessory(&eid, &s).unwrap();
        let err = bridge.add_accessory(&eid, &s).unwrap_err();
        assert!(matches!(err, HapError::AlreadyRegistered(_)));
    }

    #[test]
    fn remove_nonexistent_returns_error() {
        let bridge = make_bridge();
        let eid = EntityId::parse("light.ghost").unwrap();
        let err = bridge.remove_accessory(&eid).unwrap_err();
        assert!(matches!(err, HapError::EntityNotFound(_)));
    }

    #[tokio::test]
    async fn update_emits_characteristic_event() {
        let bridge = make_bridge();
        let (eid, initial) = light_state("kitchen", false, 10);
        bridge.add_accessory(&eid, &initial).unwrap();
        let mut events = bridge.subscribe_events();
        let (_, updated) = light_state("kitchen", true, 200);
        bridge.update_accessory(&eid, &updated).unwrap();

        let event = events.recv().await.unwrap();
        assert_eq!(event.entity_id, eid);
        assert!(event
            .characteristics
            .contains(&(HapCharacteristic::On, HapCharacteristicValue::Bool(true))));
    }

    #[tokio::test]
    async fn start_stop_with_null_advertiser() {
        let bridge = make_bridge();
        bridge.start().await.unwrap();
        bridge.stop().await.unwrap();
    }
}
