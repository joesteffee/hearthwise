# scripts/

Diagnostics that talk to a running Hearthwise HomeKit accessory. `npm install` here
first (needs `qrcode` and `fast-srp-hap`).

| script | purpose |
|---|---|
| `gen-homekit-qr.js <code> [setupId] [out]` | Write the pairing QR PNG for a setup code (`X-HM://…`). Keep the PNG out of git — it encodes a live secret. |
| `hap-srp-probe.js <host> [code]` | Full M1→M3 Pair-Setup handshake using `fast-srp-hap` (the library HAP-NodeJS uses, i.e. what an iPhone does). Prints `M3 ACCEPTED` / `M3 REJECTED`. |
| `hap-srp-probe-slow.js <host> [code] [delayMs]` | Same, but sleeps between M2 and M3 — reproduces a slow iPhone's 3072-bit modexp. Use it to prove the server's `request_timeout` is large enough. |
| `hap-verify-setup-code.js <host>` | Asserts the server's stored verifier accepts the **dashed** code and rejects the bare digits. |
| `mdns-browse.py` | Multicast `PTR _hap._tcp.local` and print every advertiser (name/SRV/TXT). Use instead of passive snooping: announce intervals are long and a 100 s capture may catch nothing. |

Note on `fast-srp-hap`: the `SrpClient` constructor's last argument is `hap` and
**defaults to true** — passing `false` selects the legacy `M1 = H(A,B,S)` form and
every handshake fails. The TLV type for `METHOD` is `0x00` (`0x01` is `IDENTIFIER`).
