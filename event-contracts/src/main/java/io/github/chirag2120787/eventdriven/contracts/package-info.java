/**
 * The public contract between services: topic names, record headers and event payloads.
 *
 * <p>Payloads are serialized as JSON. Evolve them additively (new optional fields only); a
 * breaking change needs a new event type or a new topic version.
 */
package io.github.chirag2120787.eventdriven.contracts;
