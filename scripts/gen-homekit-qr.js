// HAP QR generator: X-HM:// + 9 base36 chars + 4-char setup ID.
// Bit layout (HomeSpan QRCodes.md / esp-homekit gen_qrcode.py):
//   45-43 version(0) | 42-39 reserved(0) | 38-31 category | 30=0 | 29 BLTE | 28 IP | 27 NFC | 26-0 setup code
const QRCode = require('qrcode');
const BASE36 = '0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ';
function hapPayload(code, category, flags = 2) {
  let p = 0n;
  p |= 0n & 0x7n;            // version
  p <<= 4n; p |= 0n & 0xfn;  // reserved
  p <<= 8n; p |= BigInt(category) & 0xffn;
  p <<= 4n; p |= BigInt(flags) & 0xfn;
  p <<= 27n; p |= BigInt(code.replace(/-/g, '')) & 0x7ffffffn;
  let s = '';
  for (let i = 0; i < 9; i++) { s = BASE36[Number(p % 36n)] + s; p /= 36n; }
  return s;
}
// category 2 = Bridge (display only; Home app does not verify it)
const code = process.argv[2], setupId = process.argv[3] || '0000', out = process.argv[4];
const uri = 'X-HM://' + hapPayload(code, 2) + setupId;
console.log('URI:', uri);
QRCode.toFile(out + '.png', uri, { width: 600, margin: 2 }, e => { if (e) throw e; });
console.log('wrote', out + '.png');
