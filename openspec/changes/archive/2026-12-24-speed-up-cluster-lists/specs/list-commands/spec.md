## ADDED Requirements

### Requirement: End operations do not slow down with list length
Pushing to and popping from either end of a list SHALL cost about the same regardless of how many elements the list holds, on a standalone node and on a cluster node alike. Applying a replicated push that lands at or near an end of the list SHALL likewise not require reprocessing the whole list.

#### Scenario: Pushes to a long replicated list
- **WHEN** a cluster node pushes elements onto a list that already holds several hundred thousand elements
- **THEN** each push takes about as long as a push onto a short list

#### Scenario: Queue use on a cluster node
- **WHEN** a cluster node alternately pushes to one end and pops from the other end of a long list
- **THEN** throughput does not degrade as the list grows

#### Scenario: Concurrent pushes from two nodes
- **WHEN** two nodes push to the same long list at the same time
- **THEN** every node ends with the same elements in the same order
