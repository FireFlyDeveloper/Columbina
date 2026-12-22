const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');

const staticDir = path.join(__dirname, 'static');
const html = fs.readFileSync(path.join(staticDir, 'index.html'), 'utf8');
const app = fs.readFileSync(path.join(staticDir, 'app.js'), 'utf8');

test('coordinator pairing has one token-dialog entrypoint across Home and Cluster', () => {
  assert.equal(html.includes('id="btn-home-pair-token"'), false, 'Home should not duplicate the pairing dialog action');
  assert.equal(html.includes('id="btn-nav-pair-token"'), false, 'Cluster should not duplicate the pairing dialog action');
  assert.match(html, /id="btn-open-pair">Pair Worker<\/button>/);
  assert.match(app, /getElementById\('btn-open-pair'\)\.addEventListener\('click', openPairDlg\)/);
  assert.equal(/btn-home-pair-token|btn-nav-pair-token/.test(app), false, 'removed pairing controls must have no script references');
});
