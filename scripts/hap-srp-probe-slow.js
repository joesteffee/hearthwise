// Independent HAP SRP client using fast-srp-hap (the library HAP-NodeJS uses).
// Does not reimplement the server's math — this is the whole point.
const net = require('net');
const crypto = require('crypto');
const { SRP, SrpClient } = require('fast-srp-hap');

const HOST = process.argv[2] || '172.16.0.48';
const PORT = 51827;
const PASSWORD = Buffer.from(process.argv[3] || '735-28-196');
const DELAY_MS = parseInt(process.argv[4] || '15000', 10);
const TLV = { METHOD: 0, IDENTIFIER: 1, SALT: 2, PUBKEY: 3, PROOF: 4, ENCRYPTED: 5, STATE: 6, ERROR: 7 };

function tlvEncode(items) {
  const parts = [];
  for (const [type, value] of items) {
    let rest = Buffer.from(value);
    if (rest.length === 0) { parts.push(Buffer.from([type, 0])); continue; }
    while (rest.length > 0) {
      const chunk = rest.subarray(0, 255);
      parts.push(Buffer.from([type, chunk.length]), chunk);
      rest = rest.subarray(255);
    }
  }
  return Buffer.concat(parts);
}

function tlvDecode(buf) {
  const out = {};
  for (let i = 0; i < buf.length;) {
    const type = buf[i], len = buf[i + 1];
    const value = buf.subarray(i + 2, i + 2 + len);
    out[type] = out[type] ? Buffer.concat([out[type], value]) : Buffer.from(value);
    i += 2 + len;
  }
  return out;
}

let buf = Buffer.alloc(0);
let sock;

function post(body) {
  return new Promise((resolve, reject) => {
    const head = Buffer.from(
      `POST /pair-setup HTTP/1.1\r\nHost: ${HOST}\r\nContent-Type: application/pairing+tlv8\r\nContent-Length: ${body.length}\r\nConnection: keep-alive\r\n\r\n`,
      'latin1'
    );
    sock.write(Buffer.concat([head, body]));
    const onData = (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      const idx = buf.indexOf('\r\n\r\n');
      if (idx < 0) return;
      const text = buf.subarray(0, idx).toString();
      const m = /Content-Length:\s*(\d+)/i.exec(text);
      if (!m) return;
      const total = idx + 4 + parseInt(m[1], 10);
      if (buf.length < total) return;
      sock.removeListener('data', onData);
      resolve({ status: parseInt(text.split(' ')[1], 10), body: buf.subarray(idx + 4, total) });
      buf = Buffer.alloc(0);
    };
    sock.on('data', onData);
    sock.once('error', reject);
  });
}

(async () => {
  sock = net.connect(PORT, HOST);
  await new Promise((r) => sock.once('connect', r));

  const params = SRP.params.hap;
  const secret = crypto.randomBytes(32);

  let res = await post(tlvEncode([[TLV.STATE, [1]], [TLV.METHOD, [0]]]));
  const m2 = tlvDecode(res.body);
  if (!m2[TLV.STATE] || m2[TLV.STATE][0] !== 2) {
    throw new Error('expected M2, got ' + JSON.stringify(Object.keys(m2)));
  }
  const salt = m2[TLV.SALT], B = m2[TLV.PUBKEY];

  const client = new SrpClient(params, salt, Buffer.from('Pair-Setup'), PASSWORD, secret, true);
  const A = client.computeA();
  client.setB(B);
  const M1 = client.computeM1();

  console.log('sleeping ' + DELAY_MS + 'ms before M3');
  await new Promise((r) => setTimeout(r, DELAY_MS));
  res = await post(tlvEncode([[TLV.STATE, [3]], [TLV.PUBKEY, A], [TLV.PROOF, M1]]));
  const m4 = tlvDecode(res.body);
  const state = m4[TLV.STATE] ? m4[TLV.STATE][0] : -1;
  const err = m4[TLV.ERROR] ? m4[TLV.ERROR][0] : 0;
  let verdict = `state=${state}` + (err ? ` error=0x0${err}` : '');
  if (state === 4 && !err) {
    client.checkM2(m4[TLV.PROOF]);
    verdict += ' M3 ACCEPTED, M2 verified by client';
  } else {
    verdict += ' M3 REJECTED';
  }
  console.log(`password=${JSON.stringify(PASSWORD.toString())} -> ${verdict}`);
  sock.end();
  process.exit(0);
})().catch((e) => { console.error('client error:', e.message); process.exit(1); });
