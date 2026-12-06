// Prove the new convention against a server built from the fixed code:
// password must be the dashed 10-byte code.
const { execFileSync } = require('child_process');
// Needs `npm install` in this directory (fast-srp-hap).
const cases = [
  ['735-28-196', true],
  ['73528196', false],
];
let ok = true;
for (const [pw, expectAccept] of cases) {
  const out = execFileSync('node', [__dirname + '/hap-srp-probe.js', process.argv[2] || '172.16.0.48', pw]).toString();
  const accepted = out.includes('M3 ACCEPTED');
  const pass = accepted === expectAccept;
  ok = ok && pass;
  console.log(`${pass ? 'PASS' : 'FAIL'} pw=${pw} accepted=${accepted} expected=${expectAccept}`);
}
process.exit(ok ? 0 : 1);
