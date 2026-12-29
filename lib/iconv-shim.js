'use strict';
const dec = (b) => Buffer.from(b).toString('utf8');
module.exports = { encodingExists: (e) => /^utf-?8$/i.test(String(e)), decode: (b) => dec(b), encode: (s) => Buffer.from(String(s), 'utf8'), getDecoder: () => ({ write: (b) => dec(b), end: () => '' }), getEncoder: () => ({ write: (s) => Buffer.from(String(s)), end: () => undefined }) };
