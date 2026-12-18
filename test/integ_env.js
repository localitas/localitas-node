'use strict';

// integNodeURL is node n's URL in the integration cluster, which core's
// Makefile exports (INTEG_NODE<n>_URL): its ports are the cluster's own.
function integNodeURL(n) {
  const url = process.env[`INTEG_NODE${n}_URL`];
  if (!url) {
    throw new Error(`INTEG_NODE${n}_URL is not set: run the suite through core's make test-localitas-node`);
  }
  return url;
}

// integNodeWSURL is integNodeURL(n) for a WebSocket.
function integNodeWSURL(n) {
  return 'ws' + integNodeURL(n).slice('http'.length);
}

module.exports = { integNodeURL, integNodeWSURL };
