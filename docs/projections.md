# Projections

[Projections](glossary.md#projection) are rebuildable read models over canonical
identity and [normalized events](glossary.md#normalized-event). Wire shapes live
in [`api-v1.md`](api-v1.md) and [`api-v1-routes.md`](api-v1-routes.md); identity
and event semantics live in [`architecture.md`](architecture.md); persistence
rules live in [`storage.md`](storage.md).

The schema-v2 Project phase is the only projection writer. Adapters and the API
never write projection rows.

## Live maintenance

For each chain, the phase runner publishes a provider head and advances or
redoes Interpret and Project through that exact head. Interpret redo stamps
Project for the affected range, including a same-hash interpretation repair.
Project updates the [owned key families](glossary.md#owned-key-family) directly;
there is no second batch builder or serving-source switch.

A normal block commits its changed family keys, before-images and
[family marker](glossary.md#family-marker) together. Readers compose names,
records, permissions, resolver collections and primary claims from that
publication. They require a live marker with the current interpreter content
hash and readable lineage, and apply the route's selected-position and redo
fences. A reset rebuild remains unavailable while its marker is
`bootstrap_pending`. A failure leaves the last committed prefix intact and
fails the Project run; it does not publish partially reduced keys.

The reducers consume activated canonical normalized events in
[canonical event order](glossary.md#canonical-event-order), identity bindings,
and admitted manifests. Clears remain facts: a zero pointer, revoked approval
or empty record can replace an earlier value without deleting its key.
Name and resource changes update their own keys; reads combine the current
keys instead of republishing every name that shares a resolver. The compact
name summary and address indexes are derived within publication as described
[below](#owned-key-families). Historical child-registration membership is
retained separately for [history](#child-registration-events).

Reorg repair restores journalled before-images and replays the replacement
branch. A content-hash change or unavailable older journal requires a rebuild
from retained canonical interpreted input. Each block or rebuild range
revalidates its predecessor, input revision, phase redo state and publication
context before committing. The [reorg rules](#reorg-and-redo) and
[publication mechanics](#owned-key-families) describe resumption and limits.

Every Project SQL statement starts with a
[statement identifier](glossary.md#statement-identifier). The current family
metrics report run duration, block-transaction duration, marker lag,
duplicate anomalies and hydration; see the [monitoring runbook](runbooks/pipeline-monitoring.md).

### Follow-only hydration

On Ethereum Mainnet, a configured Project run may refresh an existing ENS/60
reverse tuple on an admitted event-silent resolver, and supported ENSv1
`text:<key>` entries whose normalized event retained the key but not the
value.[^ensnode-legacy-revresolver-l311][^ensnode-legacy-revresolver-l316][^ensnode-legacy-text-l356]
This [hydration](glossary.md#hydration) is a Project-owned overlay on the
event-derived baseline. It writes no raw facts, normalized events, verified
results, reusable execution outcomes or traces.

Only the head block hydrates. A block hydrates when it is published as an
ordinary follow block (applied directly after the
[family marker](glossary.md#family-marker), outside any repair or rebuild) and
it is the highest readable block of the stored chain lineage, by number and
hash, as Project read it when the run started. Project reads that block
itself: the target a caller passes says how far to publish, not which block is
the head. The predecessor check is unchanged, so the block must still be the
marker's child by number and parent hash. Consequently:

- Blocks applied while Project catches up publish without any hydration RPC.
  Their changed selectors wait in the work indexes and join the rolling
  selection at the head. After the reserved share for older waiting work,
  selectors changed by the head block take priority over that rolling work.
  With marker 100 and head 110, blocks 101 to 109 make no call and block 110
  hydrates.
- A block a run stops on because its block budget is spent is not the head.
  The continuation that reaches the head hydrates there. Budgets, repair,
  replay and rebuild scheduling are unchanged; no run is cut short to make a
  block the head.
- A replayed block never hydrates, including a replacement head reached by
  undo and replay at the head's own number. No rebuilt block hydrates, the
  rebuild's last block and rebuild ranges included.
- A redo that ends below the readable head, or any target below it, does not
  hydrate.
- A block that took the head's height after the run started is published
  without hydration.
- A published head is not hydrated a second time. A run interrupted before the
  head commits reads it again; after it commits, hydration waits for the next
  block. A stalled chain, or a head that was rebuilt or replayed, leaves
  values unrefreshed until then.

The head is the newest block bigname holds, not the provider's tip. After a
long catch-up, a capacity wait or a slow run it can be old, and an endpoint
that no longer keeps that block's state fails its reads; see the outcomes
below. There is no age cutoff:
[`phase_runner_project_hydration_head_age_seconds`](runbooks/pipeline-monitoring.md#project-family-work)
reports the age.

A short preparation transaction previews the head block with the normal
reducers, including resolver pointers, classification and records, and closes
before RPC. Calls use the exact block number and hash being published, never
provider `latest`. The publication transaction revalidates the predecessor,
input revision, canonical block and each result's selected identity before
accepting it. Overlay changes are journalled with the ordinary family rows.
Missing required RPC configuration refuses an eligible configured run. Undo can
restore a previous overlay; reset rebuild starts from the baseline, and later
head blocks fill missing values. Nothing here promises when a backlog is
drained: that depends on new head blocks, on the endpoint answering and on how
much other work each head block carries.

Reads go out as Multicall3 aggregates of at most 250 calls. Every selected
selector ends in exactly one of four outcomes:

| Outcome | When | What is written |
| --- | --- | --- |
| Observed | The endpoint answered the aggregate and the selector's call returned a value or an empty answer. | The value, or the empty answer, with the block it was observed at. A successful empty answer replaces an earlier value. |
| Failed call | The endpoint answered the aggregate and this selector's own call failed inside it, returned data that cannot be decoded, or returned a name or text value containing a NUL byte, which PostgreSQL cannot store. | The overlay is cleared and the attempt recorded, so the reader serves the event-derived baseline. This is a fail-closed policy; it is not evidence that the value was cleared on chain. |
| Deferred | The selector's aggregate failed as a whole while the endpoint answered other calls at the same block, and the block had no call or time left to split it further. | No value is observed. The selector moves behind the rest of its queue and records the largest aggregate it may next be sent in; a reverse tuple keeps its name and the block it was observed at (see [Primary names](#primary-names)). |
| Not observed | The endpoint did not serve the block, the block's reads ran out of time, or the block had no call left for the selector's first aggregate. | Nothing. The row, its value and the block the value was observed at are left exactly as they were, and the selector keeps its place. |

An aggregate that fails as a whole (a transport or JSON-RPC error, a timeout,
or an answer of the wrong shape) is never turned into per-selector failures.
What follows depends on what Project knows about the endpoint at that block:

- The endpoint says it cannot serve the block. Project recognises this from
  the JSON-RPC error by a fixed list bigname chose: error code -32001, or a
  message containing one of a set of fragments about a missing block, header
  or state. This holds at any point of a block's reads,
  after earlier aggregates were answered too. Every selector not yet read is
  not observed and neither kind sends another call for the block; selectors
  already read keep their results. The test is a heuristic: an endpoint that
  words the refusal differently is not recognised, and its failures are then
  handled as the next two cases; a false match only stops the reads of that
  one block.
- Nothing has been answered at the block yet. Project sends one one-call
  aggregate at the same block hash. If that fails too, the block is treated as
  not served, as above. This probe is sent only then; once any aggregate of
  the block has been answered it is not sent again. Two cases say nothing
  about the endpoint and count as running out of time instead: no time is
  left to send the probe, or the probe is cut by the block's time before its
  own 10 seconds are up.
- The endpoint has answered an aggregate or the probe at the block. Project
  then treats the failure as coming from what the aggregate holds (its size,
  its execution cost, or one selector) and splits the aggregate in halves.
  This is evidence, not proof: an endpoint can answer a small call and still
  refuse a real one, and a brief endpoint fault can fail the probe.

Splitting is bounded twice. One kind sends at most one aggregate per 250
selectors plus 16 per block. Each call is limited to 10 seconds and one
block's reads, both kinds together, to 30 seconds. A failed aggregate is
split only while its kind has a full 10 seconds for the first half, and time
for both halves and for every half already waiting, each taken at the longest
any aggregate of this block has needed (the probe is not counted). A failure
that has completed is therefore recorded before a later call can be cut. When an
aggregate cannot be split, its selectors are deferred with half its size as
their limit; halves that were never sent are deferred with their own size. A
selector alone in a failed aggregate is deferred with a limit of one. The next
head that selects them sends them in aggregates no larger than that limit, so
the splitting continues where it stopped instead of starting from 250 again.
A selector that fails every time ends up alone and costs one call whenever
its turn comes; the readable selectors that shared its aggregate are read.
An outer singleton failure still follows this rule: it is not a failed child
response and does not start the individual-record retry delay.

For each kind, a rounded-up quarter of its call budget is reserved for old
waiting work and sent first, before new arrivals can use its time. The budget
is `ceil(selected requests / 250) + 16`: 250 requests allow 17 calls, of which
5 are reserved; 269 allow 18 calls, of which 5 are reserved. Remaining calls
prefer fresh work, then unfinished old work. If one class has no work, the
other can use all unused calls. When old work yields after its reserved
calls, completed failed parents are recorded as deferred before fresh work
can exhaust the remaining time. The existing time limits still apply; this
is a service opportunity, not a promise of an answer from an unavailable or
slow endpoint.

A selector whose own call failed inside a successfully answered aggregate
waits 7,200 blocks from that attempt before becoming eligible again. At
`attempt height + 7,200` it may be selected; no empty-head tick is added. A
positive failure count with a null size limit distinguishes this outcome
from a deferred outer failure. Successful answers, including empty answers,
clear the failure count. Fresh text event/version/admission changes and fresh
reverse selector evidence clear obsolete scheduling state in the ordinary
Project reducer, even during catch-up or replay. Those resets are journalled
and undone with the event change; they never change observation provenance.
An unrelated text key on the same resolver does not reset another key's delay.

Reverse names are read before text values. While text selectors are waiting,
the reverse reads may use at most half of the block's 30 seconds, so slow
reverse reads cannot take the whole block from text; text then has all the
time that is left. A call cut short by that time says nothing about its
aggregate: its selectors and all that remain of its kind are not observed,
and the pass counts as timed out, never as deferred or unserved. These limits bound the time spent
waiting for RPC answers. Selecting the block's selectors before the reads and
publishing after them take their own time, so the limits are not a bound on
the publication. A block whose reads all fail still publishes. Every failed
aggregate is logged with its chain, block, kind, selector count and error.

Text hydration is restricted to supported inventory entries on the four
manifest-admitted legacy public resolvers `0x4976fb03…`, `0xDaaF96c3…`,
`0x226159d5…`, and `0x5FfC0143…`, whose admitted text profiles are recorded by
the pinned ENS app metadata
(upstream: .refs/ens_app_v3/src/constants/resolverAddressData.ts:L71 @ ens_app_v3@7175858)
(upstream: .refs/ens_app_v3/src/constants/resolverAddressData.ts:L88 @ ens_app_v3@7175858)
(upstream: .refs/ens_app_v3/src/constants/resolverAddressData.ts:L105 @ ens_app_v3@7175858)
(upstream: .refs/ens_app_v3/src/constants/resolverAddressData.ts:L121 @ ens_app_v3@7175858).
The transaction checks the record event position, partition version, namehash
and classification again. `project_node_record_value.hydrated_value` retains
the outcome, value, block hash and selectors; `hydrated_at_block` retains the
height; `hydration_limit` and `hydration_failures` only schedule the selector
(the largest aggregate it may next be sent in, and the reads in a row that
observed no value). The event columns remain unchanged. Successful empty reads
are `not_found`; a failed call or lost admission exposes the baseline. Each
hydrating block selects at most 250 text selectors. It reserves 63 slots
(`ceil(250 / 4)`) for the oldest stamped, eligible, unchanged work, using the
existing work index. The remaining slots prefer changed selectors, then
never-read selectors, then the oldest attempts. Unused reserved slots are
available to those other selectors. Cooling failed children remain in the
work index but are skipped before either bounded selection. The reserved scan
checks current eligibility before taking its slots; inactive overlays remain
available to ordinary cleanup selection. Selection is not a
promise that all of them are read in that block: the call and time limits
above apply. Every selected
text selector is one whose overlay is missing or no longer matches it, so
nothing served is lost when a failed call or a deferred selector clears the
overlay and records the attempt. A canonical result
survives head advancement while its selectors remain valid. Inventory readers
reject mismatched or orphaned overlays immediately, before another write.
Reverse claims use the bounded refresh policy under [Primary names](#primary-names).

Project maintains two derived work indexes with publication and undo. Text work contains only
selectors needing a read or an obsolete overlay cleared; successful canonical overlays leave
that index. Reverse work retains every eligible tuple for continuous refresh, plus obsolete
overlays awaiting clearing. Indexed attempt order chooses the rolling share before loading its
source rows. The block's changed selectors and dependents of changed record versions,
admissions, resolver pointers and claims join that share before the existing priority cut.
Refreshing these indexes touches only changed source keys and their dependents. Since reverse
keys are shared across chains, any chain's publication or undo refreshes affected mainnet work
entries; only the current mainnet source row is eligible. Rebuild ranges
refresh from their final written rows; reset clears both indexes. They retain no provider
response or independent history. Installing them on an existing database atomically resets
Project's families and publication marker; the normal rebuild repopulates them before Follow.


## Rules

- Project alone owns family rows, derived indexes, child-registration membership,
  the marker, undo journal and repair record. API and adapters cannot write them.
- Non-maintenance values must be contract-defined literals or derived from
  activated canonical normalized events; readable identity, discovery and
  authority inputs; admitted manifests and verified label preimages; the
  selected block and its lineage timestamp; another chain's readable position
  aligned to that timestamp; or family state folded from those inputs. The
  documented hydration overlays additionally use hash-pinned provider results.
  Operational timestamps and attempt counters are not protocol facts or history.
- A reducer reads the same transaction's prior key state and changes. A rebuild
  range exposes earlier blocks' pending writes to later blocks before publishing
  them together. Read composition uses one admitted database snapshot for all
  participating family inputs, rather than mixing independently fetched rows.
- Exact-name reads resolve snapshot selection first. A publication may trail the
  selected head only within the route's admitted lag; equal-height hashes must
  match. Readers fail closed when publication, canonical lineage, input content
  or selected positions cannot be proven. They do not repair missing family
  state from raw facts, adapter internals or provider answers.
- Resource-keyed reads require a readable resource identity. Record attribution
  may reach node-keyed events without a resource or logical name, but only
  through the selected pointer and the declaration, namespace and node checks
  in [Resolver and records](#resolver-and-records).
- Candidate normalized events and candidate identity/discovery effects do not
  enter product state. An independently admitted event remains activated when a
  migration correlation references it; the association alone adds no authority.
  An independently admitted `registry_announcement` still drives the watch plan.
  After an activated parent transition, child reachability may use a readable
  canonical migration association only with the active ordinary announcement,
  matching topology and nonempty evidence contained in the parent boundary.
- Coverage and support are explicit, never inferred from row presence or a
  historical ingest range. Verified provider answers remain request-scoped.

## Families

| Read model | Published inputs | Read behavior |
| --- | --- | --- |
| Exact names | Name/binding, lifecycle, wrapper, registry and pointer families | Compose selected authority, control, registration, resolver and topology |
| Alias paths | ENSv2 entry owners, physical pointer events and lifecycle associations | Walk the requested path from the admitted root registry the publication recorded and serve the reached token's exact name ([alias path](glossary.md#alias-path)) |
| Address-to-names | Address candidate indexes and current name/permission families | Admit current `token_holder` and `effective_controller` relations |
| Address-to-records | Node/record-ID inverse indexes and current inventory | Admit `resolves_to` through the same indexed-record evaluator |
| Children and labels | Child-edge candidates, parent subregistries and name summary | Filter current reachability, authority, expiry and readable display |
| Permissions | Grants, resource admin aggregates and account approvals | Compose masked powers, operators, restrictions and coverage |
| Resolvers | Classification, pointers, links and grants | Classify the resolver and page current collections |
| Record inventory | Current pointer, classification, partitions, values and links | Compose selectors, values, boundary and provenance |
| Batch lookup | Published stable name decisions, exact address relations and per-resource selected record keys | Join current spelling, primary claims and publication positions; hydrate inventories only for detail |
| Primary claims | Reverse tuples, node claims and normalization | Compose declared claim and any valid hydration overlay |
| Child registration history | `child_registration_events` | Retain direct-child registration membership by parent and event identity |

The [owned key family inventory](glossary.md#owned-key-family) maps each family
to its tables and reducer. `surface_bindings` remains identity history.
Exact-name reads select the logical name's
[authority epoch](glossary.md#authority-epoch), then fields from that epoch's
binding and resources. A released ENSv1 lease without revived custody selects
its lease, wrapper or registry-only binding as a
[released v1 authority](glossary.md#released-v1-authority) tombstone.
A name without migration proof follows the chain, including root names
([ADR 0007](adrs/0007-follow-the-chain-ens-authority.md)): a current ENSv2
binding selects ENSv2; a released or expired ENSv2 registration without a later
live reservation remains a [released v2 authority](glossary.md#released-v2-authority)
tombstone; otherwise a live ENSv1 binding selects ENSv1, and a name with no open
binding follows its history.

On chain the ENSv1→ENSv2 migration takes a `.eth` name's ENSv1 token and
registers the name in the ENSv2 `.eth` registry at the expiry of its
premigration reservation
(upstream: .refs/ens_v2_sepolia_20260916/contracts/src/migration/UnlockedMigrationController.sol:L92-L121 @ ens_v2_sepolia_20260916@366de741)
(upstream: .refs/ens_v2_sepolia_20260916/contracts/src/migration/UnlockedMigrationController.sol:L153-L165 @ ens_v2_sepolia_20260916@366de741)
(upstream: .refs/ens_v2_sepolia_20260916/contracts/src/registry/PermissionedRegistry.sol:L473-L475 @ ens_v2_sepolia_20260916@366de741);
upstream says nothing about a registration start. bigname's own rule is that the
migration does not start a new registration, so a name with an ENSv1 registrar
lease keeps that lease's `registered_at`, and a migrated name without one, such
as a subname, starts its registration at the ENSv2 grant.

## Exact-name projection

The composed exact-name row assembles current registration, authority, control, resolver,
coverage, and display context for one logical name. Ordinary lifecycle changes
within the same authority anchor preserve `resource_id`; wrap, unwrap,
re-registration, or another authority-anchor change follows the identity rules
in [`architecture.md`](architecture.md#identity-model).

The row also carries `declared_summary.ens_v1_resolver`, the node's latest ENSv1
registry resolver pointer from the registry-node pointer family
(`project_registry_pointer`): `{chain_id, address}`, or null for a zero or empty
pointer and for a node with none. Unlike the served `resolver`, it is not
admitted against the name or its authority arm, and resolution withholding does
not clear it. The `ens_v1` object serves it as `ens_v1.resolver`. A change to
the node's pointer row puts the node's name on the block's summary work list, so
the stored summaries and lookup rows follow it.

For ENSv2, current-control selection retains the binding/tombstone policy in
ADR 0007. The public registration coordinates follow the independent
[canonical lifecycle](#canonical-registration-lifecycle): latest genuine name
association selects the allocation, and passive binding closure never changes
that selection. A later detached event does not create a new association.
`resource_id` identifies the current control or registration resource. The nullable
`serving_resource_id` identifies a separate, event-derived resolver and record-serving
[serving resource](glossary.md#serving-resource) when no control binding is open. It is not a binding, registration,
address relation, or permission authority. Resolver and record readers use
`COALESCE(serving_resource_id, resource_id)`; control, relation, and permission readers use only
`resource_id`. `provenance.read_reachability.basis` names how the serving resource was
selected: `retained_registry_resolver_pointer` for an ownerless ENSv1 or Basenames registry
name (registry owner proven zero, row supported and unregistered), or
`root_registry_resolver_pointer` for an ENSv2 TLD whose root-registry token has a
current nonzero resolver pointer but no registration (typically a reservation: owner zero with
the pointer set in the same block), so no surface binding and no selected authority. That TLD
row keeps `current_authority_not_projected`: the pointer is followed from the name-linked
root-registry `ResolverChanged` to its token resource, the latest pointer on that resource
wins (a state-derived expiry clear names the resource but no logical name), and a
`RegistrationReleased` on the resource at or after the pointer withdraws it. A reservation does
not withdraw it, and the row's lifecycle summary still reports the reservation. The resource-keyed families retain unnamed releases and resolver clears, so
those facts also withdraw the pointer when the name is composed. The root
registry stores the pointer per token, for reservations too, and returns it while the label is
unexpired; a finite reservation expiry withdraws through the interpreter's derived expiry
release and pointer clear, an infinite one never does.
(upstream: .refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L150-L155 @ ens_v2@a971bd64)
(upstream: .refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L255-L258 @ ens_v2@a971bd64)
Its projection provenance stores the [source family](glossary.md#source-family)
of the event that selected the current resolver pointer. Resolver binding
summaries use that stored event provenance rather than a prior resolver row's
classification.

`provenance.authority_selection` records the selected
[authority epoch](glossary.md#authority-epoch) arm and three facts the API reads
beside it. `registry_generation` is present only on the `ens_v1` arm: `old`
when the name's ENS node has an ownership record in the 2017 registry and none
in the current registry, `current` otherwise, and always `current` for the
root ([registry generation](glossary.md#registry-generation)).
`registry_handoff_block_number` is the block of the node's first
current-registry ownership record, whatever the arm, and is absent before one
exists and for the root. Both read activated, canonical registry ownership
events by node rather than by name: a `NewOwner` counts for its child node and
a `Transfer` for its own node, and the `emitter_role` of the event tells the two
registries apart. A same-transaction registration that reconciliation marked
`registry_migrated` needs no separate reading: reconciliation keeps the
transaction's last current-registry ownership write, which already counts.
Transient removal only drops ownership writes before the last eligible one,
and a redundant write cannot remove that evidence: a same-owner `setOwner`
that derives no rows does not move the last eligible ownership position, and a
redundant `reclaim` calls `setSubnodeOwner`, whose `NewOwner` always derives
another `SubregistryChanged`
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L171-L175 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L74-L84 @ ens_v1@91c966f).
A produced fixture where the registration's provisional owner writes the
record and later hands the token and the record on shows transient removal
dropping the earlier write's `AuthorityTransferred` while the later write's
stays.
`ownerless_registry` is `true` exactly when the row is the supported ownerless
registry profile. The selected arm is kept. Such a row is unregistered, serves
no `authority` and matches no public `authority` filter, unless the name is a
`.eth` second-level name with an [implied lease](glossary.md#implied-lease).
Then `lease_without_registry_owner` is `true` as well, and the row serves its
arm's `authority` (`ens_v1`, or `ens_v0` while only the 2017 registry records the
node). A cleared ENSv1 registry record does
not end that BaseRegistrar lease: until its expiry plus grace nobody else can
register the name, and its token holder can `reclaim` the record
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L100-L104 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L171-L175 @ ens_v1@91c966f).
The row then serves the lease's registration as the implied lease paragraph
below states, `active`, `expired` or `released` by the ENSv1 schedule. Its
registrant and its `control.owner` are the token holder the lease's registrar
rows record, the latest token transfer from the first current-registry record
on included, and null when they record none. Its authority kind, registry owner
and `manager` stay absent: the zero registry owner names nobody. Its control status
is the lease's lifecycle status, `active`, `expired` or `released`. Without a lease the
profile stays `unregistered`. The token holder
is its only address relation, `owner`. With no selected binding, that relation's
row stands on the lease's resource and carries no surface binding. On a read
at a published block, address history anchors on that row only where the name
has a binding on the lease's resource at or below that block.

After the [Universal Resolver cutover](glossary.md#universal-resolver-cutover),
ENSv1-selected descendants below `.eth` share one publication-scoped ENSv2 path
decision. It reads current physical entries and pointer clears, proves the exact
registry implementation from admitted declarations or factory/announcement
history, and walks the requested label hashes from the admitted root registry,
the declaration that defines the cutover. The nearest
nonzero resolver wins before ENSIP-10 validation; a deeper non-extended resolver
can hide an ancestor wildcard.
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/universalResolver/libraries/LibResolution.sol:L22-L85 @ ens_v2_sepolia_20261001@07e55a05)

Physical pointer selection reads the latest activated, canonical pointer event
for the exact resource generation at that publication. It excludes only synthetic
canonical-name retirement (`RegistryPathExpired`, `interpreter_state`,
`registry_name_binding_expired`): retiring a canonical name does not clear its
physical entry while another live mount still reaches it. Canonical-name readers
keep those retirement clears. Real explicit zeros and registration/reset events
still clear physical pointers, and the entry's own expiry still stops its route.
The Project dependency walk uses this same distinction for later deeper changes.
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L279-L288 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L474-L513 @ ens_v2_sepolia_20261001@07e55a05)

The retained resolver survives only when the selected target matches ordinary
child pointer admission: directly, for a node-based ENSv1 resolver, or through
the ENSv1 mirror. At the requested node itself, the mirror's target may also be
an admitted PermissionedResolver, read through its node link. A
proven absence sets `unresolvable_reason`; a different or unproved target sets
`resolution_unsupported_reason`. Both withhold the record-serving resource and
direct topology without changing ownership, registration or authority coverage.
For a mirror, the inner target must have a supported classification declared in
its pointer's namespace before it can be treated as a known target. This proof
is independent of the mirror record row's structural rejection reason.
See the [API reasons and limits](api-v1.md#expiry-and-grace).

For a recognized WrapperRegistry, retained activated `MigrationApplied` evidence
must match the factory deployment and registry announcement before its salt can
identify the immutable original wrapper node. Generic factory salt alone does
not prove that node. The original child supplies fuse/owner eligibility; the
mirror reads the full requested name after rebinding. Positive stored registry
expiry disables fallback even after that expiry passes. Unwrap preserves the
NameWrapper fuse data used by this rule. Eligibility reads the latest ENSv1
owner-setting event's exact retained `owner_getter`, independently of the public
owner display. A nonzero admitted Graveyard getter remains nonzero for this test;
literal zero and registry-self zero-equivalent getters fail it. Missing or
unmasked getter evidence remains unknown, and ENSv2 owner events do not supply
this ENSv1 predicate.
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/migration/LockedWrapperReceiver.sol:L148-L164 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/WrapperRegistry.sol:L312-L327 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v1/contracts/wrapper/ERC1155Fuse.sol:L269-L279 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L123-L131 @ ens_v1@91c966f)

`declared_summary.topology` is the lookup engine's routing input
(`architecture.md` § `verified_queries`, `execution.md` § Resolver-record
lookup). The snapshot reader composes it in a fixed order, selecting the first
applicable shape: observed wildcard paths, ownerless
ENS registry pointers, then exact-surface direct ENS names, then Basenames
transport. The direct shape covers an ENS name bound through its selected
`declared_registry_path` binding on either [authority arm](glossary.md#authority-epoch):
one `registry_path` hop for the binding, one `resolver_path` hop for the
projected exact resolver (a declared ENSv1 mirror resolver stays the mirror
address), empty `subregistry_path`, null wildcard and transport detail,
and `version_boundaries` copied from the binding resource's
composed inventory
`record_version_boundary`. A bound name whose exact
resolver is null keeps no topology so the Universal Resolver discovery route
classifies it from the absent shape, and a bound name whose binding resource has
no inventory row is skipped because the engine requires the copied boundary to
equal the inventory row's. Whether a verified read may then execute for the
name's arm is decided per deployment profile by the `ens_execution` manifest's
`verified_authority_arms`, not by the topology.

When a retained direct-registry authority first becomes name-addressable, its
[`state-derived normalized event`](glossary.md#state-derived-normalized-event)
of kind `SurfaceBound` carries the observed registry owner. The exact-name
control summary exposes that owner, its registration authority context identifies
the registry-only anchor, and the effective-controller address relation includes
the owner; `control.status` remains null unless another selected authority event supplies it.

ENSv1 wrapper lifecycle and fuse effects are projected from canonical wrapper
facts. During registrar grace, the holder and lifecycle state remain visible,
while owner modification, transfer, and effective-controller membership stop at
grace start.[^v1-wrapper-grace-expiry][^v1-wrapper-grace-authority] Expired
wrapper fuses are projected as zero, matching NameWrapper `getData`; an expired
emancipated or locked position reports wrapper_state=lapsed and contributes no effective
holder powers because that read clears its owner.[^v1-wrapper-expired]



ENSv1 BaseRegistrar lifecycle rows (`RegistrationGranted`, `RegistrationRenewed`,
`ExpiryChanged`, `RegistrationReleased`, and the registrar's `TokenControlTransferred`) can carry
no `logical_name_id`, because the registrar's own events identify a lease by labelhash only
(upstream: .refs/ens_v1/contracts/ethregistrar/IBaseRegistrar.sol:L10-L20 @ ens_v1@91c966f).
The family lifecycle fold associates such a row with its name, by exact identity and never by label or
time. Only these `ens_v1_registrar_l1` rows are named this way. A row of any other source family
that carries a resource but no name, for example an ENSv1 registry row written before the label
was known, keeps no name: it stays out of the name's `created_at` and provenance lists, as
before registrar rows were joined by resource identity.

- **Through the lease's own binding.** A name-less row whose `resource_id` has a binding
  candidate, open or closed, to a surface with the row's namehash is associated with that name. This
  is what a controller event that names the lease later, or a
  [registrar surface snapshot](glossary.md#registrar-surface-snapshot), makes possible.
  A row on the same resource with a different namehash is not attached.
- **Through a wrap.** A wrapped `.eth` name is bound to its NameWrapper resource, so the lease is
  reached from the selected wrapper binding's `SurfaceBound` row by one of two rules:
  1. *A named grant in the wrap's own transaction.* When a controller event creates the lease
     (today's mainnet manifest), that event follows `NameWrapped` in the registration
     transaction, so the wrap could not record the lease and
     `wrapped_registrar_resource_id` is `null`. The grant carries the name, and sharing the
     wrap's transaction identifies it.
  2. *The recorded link.* When the BaseRegistrar's own event creates the lease, or the name is
     wrapped in a later transaction, the lease exists before `NameWrapped` and the wrap records
     its `resource_id` in `wrapped_registrar_resource_id`. The registrar rows are name-less, so
     there is nothing else to match on; the link plus equality of the wrap's node and the row's
     namehash identifies them. These rows are also associated by the lifecycle fold, from any `NameWrapped`
     binding row of the name that recorded the lease, so the statement that collects each
     name's authority events joins events to names by a plain equality on the name and never
     searches the rows that carry no name. The registrar `Transfer` into the NameWrapper in the
     wrap's own transaction is not named this way.

  Both rules stay because both shapes exist in stored events: rule 1 alone cannot see name-less
  registrar rows, and rule 2 alone would drop the registrar lease, and with it `registered_at`
  and the registrar expiry, from every name registered through the NameWrapper under a manifest
  where the controller event grants the lease.


  (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L264-L268 @ ens_v1@91c966f)
  (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L289-L305 @ ens_v1@91c966f)
  (upstream: .refs/ens_v1/deployments/mainnet/WrappedETHRegistrarController.json:L656 @ ens_v1@91c966f)

The served registrant of a wrapped name follows the chain: the `NameWrapped` owner, then each
later NameWrapper transfer. The registrar `Transfer` that moves the token into the NameWrapper
during a later wrap is left out of the registrant fold: it is custody moving to the wrapper
contract, not a change of holder, and the person who holds the name afterwards is the
`NameWrapped` owner recorded next in the same transaction.
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L264-L268 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L894-L903 @ ens_v1@91c966f)

`declared_summary.registration.resource_id` names the registration of an ENSv1 name by its
BaseRegistrar lease: the selected registration's own resource, or the lease the current wrapper
binding leads to by the two rules above. It is the lease whether the name was wrapped at
registration or later, and stays the same through unwrap and rewrap. It is `null` when the name
has no registrar lease (a wrapped subname) and for ENSv2 registrations; the API then uses the
bound resource.

The family lifecycle inputs retain these registrar and wrapper associations.
Read composition uses the same identity links after incremental publication,
undo and rebuild, including a retained lease whose binding is now closed.

A registry-only binding reads the events of the binding it replaced only up to the position where
it opened; nothing later on that resource can decide control. When the binding it replaced was a
NameWrapper binding, the NameWrapper token names no registrant: the registry record has left the
NameWrapper, so the old token holder is not the owner. The lease the name kept is the one
exception. After a registrar token is transferred without `reclaim` the name still has its
BaseRegistrar lease, and that lease goes on being renewed, and in the end lapses, under the
registry-only binding. So `RegistrationRenewed`, `ExpiryChanged` and `RegistrationReleased` rows
of the `ens_v1_registrar_l1` family on exactly that lease's resource still reach the
registration after the handoff. A renewal updates its expiry and `latest_event_kind`;
`registered_at`, the registrant, the selected binding and every `control` field other than the
repeated expiry stay as they were. `renew` writes only the lease's expiry, and the registrar
writes the registry owner only when registering and in `reclaim`, so a token transfer alone
leaves the registry owner unchanged.

That lease's token can be transferred again, still without `reclaim`. Such a
`TokenControlTransferred` row of the `ens_v1_registrar_l1` family on exactly that lease's
resource, positioned after the binding opened, reaches the registrant and nothing else: the
registration's `registrant`, the repeated `control.registrant` and
`provenance.registrant_event_id` follow the token to its new holder, and so does the served
owner, `control.owner`, which is composed from the registrant. The registry owner, the selected
binding, its `registry_only` authority kind, the resolver, `latest_event_kind` and the lease's
`resource_id`, `registered_at` and expiry stay as they were. The transfer is read into the
registrant-naming rows only; it never enters the event stream the control folds read, so a
registrar token transfer moves the owner but cannot decide the manager while the registry-only
binding is the authority. A later renewal and the lease's release then behave as they do without
the transfer.
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L157-L169 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L148-L150 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L172-L175 @ ens_v1@91c966f)

The registry-only binding stands for one lease at a time, and that lease can change. After the
retained lease has been released, a controller can grant the name again with `registerOnly`,
which mints a new token and writes the expiry without touching the registry: the registry-only
binding stays the name's only open one and the successor lease gets no binding of its own. The
binding then stands for the successor lease. A grant qualifies when it is a
`RegistrationGranted` of the `ens_v1_registrar_l1` family and registrar authority kind that
carries the name and the surface's namehash on another resource, positioned after the binding
opened and after a `RegistrationReleased` of the lease the binding replaced; the latest
qualifying grant is the name's lease, so a further release and `registerOnly` move it again,
and that lease's grant, renewals, expiry changes and release reach the registration the same
way the retained lease's did. The registration takes the successor
lease's `resource_id`, `registered_at`, expiry and registrant, and is `active` again with no
`released_at` and no `lapsed_registration`. The repeated `control.registrant` and expiry follow
it, and so does `control.owner`, composed from the registrant: the successor's holder owns the
name. The selected binding, its `registry_only` authority kind and the registry owner stay as
they were. Rows of any other kind or source family, and
lease rows on any other resource even when they carry the name (an earlier lease of the same
name, granted before the binding opened; a grant observed before the lease the binding stands
for was released; or a resource the name was never bound to), stay outside the window. A grant by
`register` writes the registry owner in its own transaction, so it opens a binding of its own
and is selected the way any re-registration is.
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L118-L152 @ ens_v1@91c966f)

A registry-only binding can follow another registry-only binding of the same name and arm: a
registry `Transfer` opens one, a `reclaim` closes it without opening a lease binding, and a later
registry `Transfer` opens the next. A registry owner change writes no registrar state, so the
later binding stands for the same lease as the one it replaced. When a binding's predecessor is
a registry-only binding that stands for a lease, the binding takes that predecessor's whole
handoff (the binding it replaced and its position, the wrapped registrar lease and node that
binding recorded, and the lease with its position) instead of taking the registry-only
predecessor itself as its lease. The registration then keeps the lease's `resource_id`,
`registered_at`, expiry and registrant through any number of such bindings. A registrar grant
that moves a registry-only binding's lease (the successor lease above) moves it for every later
binding that carried that handoff over, including one opened later in the grant's own block,
which Project builds before it reaches the block's grants.
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L60-L69 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L171-L175 @ ens_v1@91c966f)

A name the January 2020 registrar migration moved has its lease from the migration's own
transaction. The migration emitted the BaseRegistrar's numeric `NameRegistered` in the
transaction that wrote the name's first current-registry record, and no controller event, so
the registrar adapter interprets it as the lease's grant, named by the name's namehash whether
or not its label is known ([storage semantics](storage.md)). A name selected through a
registry-only binding that stands for no lease, or through no binding once its registry owner
is zero (the ownerless-registry profile above), still reads a lease. When a renewal is a lease's
first row, the adapter mints the lease's resource there and derives a `RegistrationGranted`
beside the renewal. The lease is the
name's [implied lease](glossary.md#implied-lease): the resource of the name's latest own
`RegistrationGranted`, `RegistrationRenewed`, `RegistrationReleased` or `ExpiryChanged` row of
the `ens_v1_registrar_l1` family with registrar authority kind, at or after the name's first
current-registry record. Those four kinds on that resource reach the registration. Its token
transfers from the first current-registry record on reach the registrant, under any later
registry-only binding or none. A `reclaim` after a cleared record opens such a binding but moves
no token. The registration then serves the lease's `resource_id` and identity, its expiry and
`ens_v1.expires_at`, and `active`, `expired` or `released` by the ENSv1 schedule. A released
lease is `released` even when its release carries no expiry. `registered_at` is the time of
the first current-registry record's block, the migration's own registration block, or of the
lease's first row when the node has none. A grant a controller registration or the
BaseRegistrar's own `NameRegistered` wrote dates the lease itself. The derived grant does not,
and its zero-address registrant names no holder. A lease whose only grant is the derived one
dates from the first current-registry record under a NameWrapper binding or a registry-only
binding that records the lease too, and every ENSv1→ENSv2 migration path keeps that start. The
selected binding, its authority kind and the registry owner stay as they were. A name whose
binding records a lease with registrar rows, a name with no binding outside the
ownerless-registry profile, a wrapper-selected name, a name selected under ENSv2 and any name
other than a `.eth` second-level name have no implied lease. A migrated name never renewed is
released by its lease's schedule like any other lapsed `.eth` name. A `.eth` second-level name
selected through a registry-only binding whose node only the 2017 registry recorded, with no
`ens_v1_registrar_l1` row of the name and no live ENSv2 entry, was never registered: the row
serves `unregistered` with no registration or control field, no `owner`, `manager` or
`authority`, stands on no binding and relates no address as an owner or manager, and
`provenance.authority_selection.old_record_without_lease` records why. The current registry
reads the 2017 record's resolver while it has no record for the node, so the row keeps the
node's retained registry resolver pointer as its serving pointer: it serves records through it
and under `resolves_to`, and a child list serves it no owner. As for an ownerless name, the
resolver's `bound_names` list it only when the resolver's family enumerates bindings. The
name's subnames keep their own registry records.
(upstream: .refs/ens_v1/contracts/registry/ENSRegistryWithFallback.sol:L18-L24 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L130-L155 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L157-L169 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L172-L175 @ ens_v1@91c966f)

On a cut-over chain an ENSv1 `.eth` name with an ownerless ENSv2 reservation keeps its lease's
`registered_at` and identity, unless an ENSv2 registration of the name came after the lease and
before the current ENSv2 entry. An earlier reservation is not such a registration: premigration
reserves a name only for its ENSv1 lease, so a reservation that was replaced by a later one
stood for the same lease. A reservation already expired when written is never live
(`docs/architecture.md`, authority selection) and supplies none of an ENSv1-selected name's
dates. A re-reservation keeps the entry's token and resource, so it lands on the key of the
reservation it replaces and ends it: a live reservation that lapsed before it supplies none
either. The re-reservation still counts as the name's latest ENSv2 entry, so an older entry of
the name, a release included, supplies none either. Premigration reserves at the lease's expiry
plus 62 days, so a lease more than 62 days into its 90-day grace is reserved already expired, and
a later run reserves the name again once it reads as available. Until then the
lease serves its own expiry and the ENSv1 grace, a renewal included, and the release Interpret
derives for that reservation ends nothing.
(upstream: .refs/ens_v2_mainnet_20261002/contracts/script/preMigration.ts:L775-L792 @ ens_v2_mainnet_20261002@b1f97b91)
(upstream: .refs/ens_v2_mainnet_20261002/contracts/src/registrar/BatchRegistrar.sol:L48-L72 @ ens_v2_mainnet_20261002@b1f97b91)
(upstream: .refs/ens_v2_mainnet_20261002/contracts/src/registry/PermissionedRegistry.sol:L486-L494 @ ens_v2_mainnet_20261002@b1f97b91)

The release of the retained lease releases the name like any other lapse. On chain the registry
keeps the owner and resolver it held after an ordinary lapse too; what makes a lapsed `.eth`
name available again is the registrar, whose `ownerOf` reverts once the lease is past its expiry
and whose `available` is true once it is past grace. ENSv2 draws the same line inside the
registry: it checks expiry on every read and returns no resolver and no subregistry for an
expired label. The handed-off name is therefore not the one exception. It becomes a
[released v1 authority](glossary.md#released-v1-authority) tombstone: `status` `released` with
the lease's `released_at`, and no current owner, manager, registrant, authority, control,
resolver or records; the address listing drops it and a name-filtered permissions request
selects nothing, as for any released name. The tombstone selects the registry-only binding,
which stands for the released lease the way the closed NameWrapper binding stands for a wrapped
one. It fires only for the lease that binding stands for (the lease it replaced or, once that
was released, the successor lease `registerOnly` granted under it: the one lease whose lifecycle
rows the window admits past the binding's position), released by a registrar row that arrived
after the binding opened, and only when that binding is the name's only open one. A successor
lease needs no binding of its own for this. A release of an earlier lease carrying the name,
whether it came before the name was registered again or is observed after the handoff, does not
release the live registration, and neither does the replaced lease's release once a successor
lease is the name's. A release at the very position where a registry-only binding opened is the
release that handed the name over itself; that revived registry-only custody is unchanged.
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L71-L76 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L100-L103 @ ens_v1@91c966f)
(upstream: .refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L249-L257 @ ens_v2@a971bd64)

A lease registered through the NameWrapper that lapses past grace is released like any other:
the registrar's `ownerOf` reverts and the name is available again. Its registrar resource never
had a binding, so the [released v1 authority](glossary.md#released-v1-authority) tombstone
selects the closed NameWrapper binding that stands for the lease, found by the same two rules as
above: the recorded `wrapped_registrar_resource_id`, or a named grant in the wrap's transaction.
The rule starts from a registrar `RegistrationReleased`, so it does not fire when only the
NameWrapper's own expiry has passed and the registrar lease, renewed on the BaseRegistrar
directly, is still live; that name is not released. In that state the NameWrapper reports no
owner for a name whose `PARENT_CANNOT_CONTROL` fuse is burned, which every wrapped `.eth`
second-level name has, so `registration.registrant` and `control.registrant` are `null` from the
first block whose timestamp is past the NameWrapper expiry, together with the already cleared
`wrapper_state` and token-holder relation, which the API serves as the `owner` address-to-name
relation. A renewal through the NameWrapper moves its expiry and
restores all of them.
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L843-L856 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L1013 @ ens_v1@91c966f)

A tombstone keeps `registration.expiry`, the lapsed lease's own expiry, and adds
`registration.lapsed_registration = {owner, authority_kind, authority_key, released_at,
release_kind: "expired"}`:
the holder selected by the registrant fold at the release, and the authority the released
lease binding's resource had before its closing epoch (the NameWrapper for a lease that lapsed
while wrapped). The registrar's `RegistrationReleased` row names the BaseRegistrar token owner
it ended. For an unwrapped lease that is the holder, and the fold reads it. For a wrapped lease
it is the NameWrapper contract, so the fold skips the release and the holder is the NameWrapper
token owner at the release: the `NameWrapped` owner, then each later NameWrapper transfer. The
fold recognizes the wrapped lease by the same two rules as above, the recorded
`wrapped_registrar_resource_id` or a named grant in the wrap's transaction, so the NameWrapper
contract is never served as the lapsed holder under either manifest shape. An unwrapped lease
becomes a tombstone only when no ENSv1 registry owner can take the node over at the release,
for example after `registerOnly`, which does not write the registry; its `authority_kind` is
`registrar`. `released_at` is the timestamp of the block at which the adapter settled the
release, the first block whose timestamp is after the lease's expiry plus the 90-day grace
period. The API serves `authority_kind` as `lapsed_registration.held_through`, only for the
values `registrar` and `wrapper`, and does not serve `authority_key`.
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L118-L127 @ ens_v1@91c966f) `registration.registrant`, `authority_kind` and
`authority_key` stay `null`, so nothing that reads current state (address-to-name relations,
permissions, counts) sees the lapsed holder.
A lease whose release revives its registry custody is not a tombstone: it keeps the
registry-only selection and its registration fields, and adds the same block with the lease's
registrant as `owner`, when that selection is supported. Its current-state readers still see
no holder, because a released name serves no `owner` or `manager` and lists under no current
relation.
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L71-L76 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L101-L104 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L157-L169 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L265 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L297 @ ens_v1@91c966f)

An ENSv2 `RegistrationReleased` for the canonical allocation or its proved continuation
carries `lapsed_registration` when its `source_event` is `RegistryPathExpired` or
`LabelUnregistered`. A release on another control tombstone cannot supply that block. Its exact shape is
`{owner, held_through: "registry", released_at, release_kind}`: the last registry
token holder on the selected lifecycle key, from its grant, transfer or release.
For `RegistryPathExpired`, `release_kind` is `expired`. The registration keeps its expiry
and applicable grace, and `released_at` is the retained path-release time. For
`LabelUnregistered`, `release_kind` is `unregistered`. The canonical scheduled expiry
and grace remain, and `released_at` comes from that event's canonical block timestamp, already loaded with the
lifecycle facts. The unregister payload itself does not contain that time. Fields remain
null when their retained evidence is unavailable.

The distinction reflects `.eth` renewal eligibility: the registrar admits an expired
registration in grace only while the registry retains its latest owner; unregister burns
the token. This is not a grant of renewal powers to the former holder.
(upstream: .refs/ens_v2_sepolia_20260916/contracts/src/registrar/ETHRegistrar.sol:L270-L292 @ ens_v2_sepolia_20260916@366de741)
(upstream: .refs/ens_v2_sepolia_20260916/contracts/src/registry/PermissionedRegistry.sol:L224-L235 @ ens_v2_sepolia_20260916@366de741)
(upstream: .refs/ens_v2_sepolia_20260916/contracts/src/registry/PermissionedRegistry.sol:L353-L362 @ ens_v2_sepolia_20260916@366de741)
Other ENSv2 release causes, including a displaced registration released by the
`TokenRegenerated` decoder, remain released without a `lapsed_registration` block. Bigname
does not classify those releases as an explicit unregister or expose them through
`relation=former_owner`. A later registration removes the block, so a row never carries
another registration's former holder. An ENSv1 lease that an ownerless ENSv2 reservation
continues keeps its own block after the lease is released, while the reservation's schedule
is still `active` or `expired`. That block names the lease's holder, so it keeps the lease's
own `release_kind` and `released_at` when the reservation is unregistered, before or after
the lease is released. The former relation reads this block only and does not restore any current authority
relation or permission.



Declared ENSv2 exact-name rows come from the admitted root and registry
families, with registrar events adding history and renewal expiry. A name whose
selected ENSv2 registration carries no authority refusal is supported without a
registrar event; see
[architecture](architecture.md#ensv1ensv2-current-authority). Resolver,
reverse, primary-name, and execution behavior outside those admitted sources does
not become exact-name truth.

Within the selected ENSv2 registration lifecycle, `control.registry_owner`
follows the latest canonical ownership event, including
`TokenControlTransferred.to`. This represents the registry token's owner;
role-only permission changes do not transfer it.[^owner-v2] Lifecycle and resource
association still bound the eligible events. ENSv1 and Basenames retain their
separate registry-owner and registrar-holder meanings.[^owner-v1][^owner-bn]

For Basenames, exact-name truth comes from the admitted Base registry,
registrar, and resolver families. Base primary-claim intake and L1 compatibility
transport do not create alternate exact-name rows.[^bn-readme-l70][^v1-l2rev-base-deploy][^v1-l2rev-event]

## Address and child collections

Address-to-name collections start from the current family address indexes and
compose each candidate's selected name, lifecycle and permission relations in
the admitted publication snapshot. Relation vocabulary is `token_holder`,
`effective_controller`, and `role_holder`; the API serves `token_holder` as `owner`,
`effective_controller` as `manager`. The `token_holder` relation is the name's composed
`control.owner`, the owner its row serves, so the `owner` field and relation agree: the token
holder, else, for a name with no token (an unwrapped subname), its registry owner. A name whose
selected binding has no token lineage is not always tokenless: after a `.eth` token transfer
without `reclaim` its owner is the token's new holder and its registry owner is only its
`manager` ([registry-only handoff](glossary.md#registry-only-handoff)). A released name has
neither relation, as it serves neither field. Project indexes every
candidate address under both `token_holder` and `effective_controller`, a superset the read
narrows, and writes no `registrant` rows. Surface is the default unit;
resource deduplication is explicit. These ordinary listings describe current
relations. For a node an ENSv1 registry `NewOwner` created, the address index
also holds, as `token_holder` and `effective_controller` under the node's `<namespace>:<node>` id,
the node's registry owner facts and the owner each such `NewOwner` reported,
whether or not a surface names the node. Under the same id it holds the
recipient of the latest registrar transfer of the node's `.eth` lease, even
when no surface names the lease, and does the same for a Basenames lease, whose
node has no registry-child rows, so the recipient is the only address indexed
under its id until a surface names it: after a token transfer without
`reclaim` that recipient holds the token while the previous holder keeps the
registry record
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L171-L174 @ ens_v1@91c966f)
(upstream: .refs/basenames/src/L2/BaseRegistrar.sol:L319-L330 @ basenames@1809bbc).
A candidate with no
[name surface](glossary.md#surface-name-surface) composes no name row; the read
lists it only when the child relation below lists it under its parent and
serves the requested address as its owner, with the child relation's name and
the node's registry-only resource, and with no surface binding, under both
`owner` and `manager`. A candidate whose surface stores no raw label bytes
composes a name row like any other surface, so the read lists it once, from
that row, and this fallback skips it.

A third relation, `role_holder`, lists the holders of an ENSv2 registry role
on a name's selected registration resource. `PermissionedRegistry` keeps
per-account roles on each registration's token resource, and a holder can act
on the name within them without owning the token, for example change its
resolver or subregistry.
(upstream: .refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L142-L155 @ ens_v2@a971bd64)
Any role counts; the `was_reserved` marker alone does not, because it
authorizes nothing.
(upstream: .refs/ens_v2/contracts/src/registry/libraries/RegistryRolesLib.sol:L47-L48 @ ens_v2@a971bd64)
A role holder is not an `effective_controller`. The read takes the holders
from the served permission rows of the resource (the F8 grants with registry
scope after the read-time masks `GET /v1/permissions` applies), not from the
address index: the candidate names are the names bound to a resource on which
the address has such a grant, and the composed name keeps the holder only
while that resource is its selected resource. Only the requested address's
grants are read, so the membership read does not process other holders' grants
on the same registration. A request whose explicit relation set excludes
`role_holder` skips both role-candidate discovery and role-grant loading;
unfiltered reads and sets including `role_holder` retain them. This does not
bound the request's ordinary ownership enumeration or other work. A role held on the registry root
reaches every name in the registry, and an ENSv2 registry operator approved
with `setApprovalForAll` holds the token owner's roles rather than a grant of
its own, so neither adds names to an address's collection. Reverse lookup does
not serve this relation.
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L622-L636 @ ens_v2_sepolia_20261001@07e55a05)

Raw unbounded diagnostic address history separately includes retained
controller and permission evidence, including former controllers, as documented
in [the audit route contract](api-v1-routes.md).

The node and record-ID inverse indexes supply candidates for `resolves_to`.
The reader composes each candidate's current record inventory and admits it only
when the forward indexed evaluator answers `success` with a nonzero 20-byte
address (`0x` and 40 hex digits, stored lowercase). This includes a name with a
serving resource but no control authority: its binding and control-resource
fields remain null, while its record resource is required. Zero, cleared and
other-length values do not match. Decimal coin types whose value is 20 bytes
can contribute; `coin_type=evm` narrows the read to EVM types.

The ENSIP-19 default address (`addr:2147483648`) contributes only when the
current resolver declares `ensip19_default_address`. The reader uses the same
exact-entry precedence and scoped coin-60 zero-address absence rule as
`bigname_domain::resolver_read::evaluate_indexed_record`. An exact success wins;
a retained exact absence blocks the default only under the documented rule.
The indexes accelerate candidate selection and do not authorize answers on
their own. Undo, pointer changes, version resets and classification changes are
visible through current family composition. `resolves_to` is a record relation;
`relation=any` does not include it.

Child readers compose direct and classified relations from family candidates. For registry
events from ENSv1, the reader first filters the relation by the parent's
ENSv1→ENSv2 migration path: `unwrapped`, `unlocked_wrapped`, and
`emancipated_child` parents retain no ENSv1 children, while `locked_wrapped` and
`locked_child` parents retain only a [migratable child](glossary.md#migratable-child)
through their [migration registry](glossary.md#migration-registry-wrapperregistry).
An unknown activated path is a data-integrity failure. Child authority
selection then keeps only the arm the child's own authority selects; cross-era
recency never chooses the arm. A released ENSv2 child is a released v2
authority tombstone and publishes no relation on either arm; a child publishes
its ENSv1 relation only when its own selected arm is ENSv1 and the relation
survived that filter. Any entry the child has had in the parent's migration
registry, released or not, makes it non-migratable, so a released child of a
locked parent publishes no relation while its ENSv1 wrapper binding is open. A surviving locked-path row cites the matched association's stable
logical-edge and correlation identities plus its source manifest; its row-level
manifest version therefore accounts for the association that authorized the
migration registry. Its `normalized_event_ids`, `event_identities`,
`raw_fact_refs`, and `manifest_versions` arrays are independent evidence sets,
not positionally aligned tuples; an input contributes only the identifiers it
actually owns.
Reachability is per parent relation, not transitive: hiding a parent-to-child relation does not itself hide that child's children.
An ENSv1 or Basenames registry child's owner is its node's current registry
owner, from the node's latest owner-setting registry event, not the owner the
edge's `NewOwner` reported: a later registry `Transfer` moves it. The owner is
the registry's owner getter view, so an owner the registry reads as zero is
zero. An unmasked 2017 registry owner word serves its low 20 bytes as the
child's display owner, as the fallback registry's typed read returns it
([architecture](architecture.md)); it still names no control owner. A child with no
owner, or whose name summary records a zero-owner transfer, publishes a relation
only while it has a serving resource. The readers serve that owner as the child's `manager`,
and as its `owner` when no nonzero holder of a lease the registrar retains at the node is
known; otherwise a child with no name surface serves that lease's holder as `owner`.
A child with no name surface serves that owner only
while its node's ENSv1 or Basenames registrar lease, if it has one, is not released: the
readers serve a released one with no owner, although its registry record survives: expiry
never writes the registry, and the registrar writes it only on a registration other than
`registerOnly`
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L147-L149 @ ens_v1@91c966f)
(upstream: .refs/basenames/src/L2/BaseRegistrar.sol:L414-L425 @ basenames@1809bbc)
(upstream: .refs/basenames/src/L2/BaseRegistrar.sol:L265-L276 @ basenames@1809bbc)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L122-L128 @ ens_v1@91c966f)
(upstream: .refs/basenames/src/L2/BaseRegistrar.sol:L248-L250 @ basenames@1809bbc)
or a `reclaim` by a live token's holder or an address it approved
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L171-L174 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L42-L50 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L71-L76 @ ens_v1@91c966f)
(upstream: .refs/basenames/src/L2/BaseRegistrar.sol:L327-L330 @ basenames@1809bbc)
(upstream: .refs/basenames/src/L2/BaseRegistrar.sol:L458-L466 @ basenames@1809bbc)
(upstream: .refs/basenames/src/L2/BaseRegistrar.sol:L173-L176 @ basenames@1809bbc).
For registry
events that expose only a labelhash, The reader composes the child name from a
verified label preimage when one exists and its normalization verdict is true,
and leaves the name columns null when none does — the labelhash and child node
are proven, the label is not. Reads name such a child by the [non-name
form](glossary.md#non-name-form)
`[<labelhash-without-0x>].<parent-name>`, built from the parent's served
name, and returns those same bytes in both name fields. The parent's served
name is its stored spelling, or its [rendered name](glossary.md#rendered-name)
when its surface stores no raw label bytes, so the children of such a parent
are listed and counted under it, at any depth. A preimage whose label
bytes are not valid UTF-8, or contain a NUL, is a third state: Composition retains
the whole child name as raw bytes with no decoded form, and reads escape-encode
that whole string, parent portion included. A preimage whose bytes decode but
fail the verdict is a fourth state: the text is a valid string but not a name
for the proven node — serving it would attach a spelling that re-hashes to a
different node — and escaping it would serve the same misleading text, so
Composition keeps the raw label bytes, withholds the decoded text and both name
columns, and the placeholder serves. A child whose own surface at the
publication stores no raw label bytes has a name row, which never serves the
escape form, so its child row serves the placeholder in the third state too
and both routes name the child alike. None of these shapes is a name: the
placeholder is accepted as a [name input](api-v1.md#name-inputs) for the node,
and the escape form is not. A preimage improves readability but does not create ownership or
exact-name authority. ENSv2 direct and linked
children derive from admitted graph events rather than token enumeration, and
join the child's own active surface, so none of the name-less shapes arises
there.[^v1-registry-l45][^v1-registry-l82][^v2-events-l49][^v2-events-l75]

Chain-observed label preimages are shared across namespaces. Child readers join
verified preimages to the proven labelhash in the selected family snapshot;
label evidence improves display without introducing authority.

## History

History routes read normalized events, not a current projection cache. Product
surface, resource, and address scopes filter the same canonical,
consumer-visible event set: ordinary rows and
`consumer_visibility=activated` rows only. Candidate rows and
`migration_event_associations` remain available to diagnostics. An association
never removes or duplicates the independently admitted ordinary event it
references. One V1 registry resolver log can have a registry-resource row for
reads and a distinct control-resource row so both resource links survive
replay. Product history returns the control-resource row once and suppresses the
additional row carrying the registry resource link; raw diagnostics returns both normalized rows. Without
a distinct control resource, the sole registry-resource row remains
product-visible. An ENSv2 registry that emits a registration's `SubregistryUpdated` and
`ResolverUpdated` before its `TokenResource`, as the 2026-12-07 Sepolia registries do, leaves
those pointer rows without a resource. Interpret restates each pointer, with the resource, at
the `TokenResource` log. The restated row takes the pointer row's name: the token's name, its
shadow name, or none for a token in a registry nothing mounts yet. Project keys the resolver
by that row. It keys the subregistry by
name, so the early row already writes it, and the restated row writes the same value.
Contract, resolver and a name's `scope=name` history leave the restated row out, so each lists
the change once, at the pointer log. Registration-keyed history, `GET /v1/events?registration_id=`
and a name's or an address's `scope=registration`, cannot admit the pointer log's row, which has
no resource, so it lists the restated row instead: once, at the `TokenResource` log, with the
registration. History of a name or its resources, a name's or an address's `scope=both`,
`GET /v1/events?name=` and `?address=`, lists the pointer log's row only by its name, so it
leaves the restated row out only when it reads that name. It lists the restated row of a token
with no name, whose pointer log row has neither a name nor a resource, and of a registration
read under a later name once its registry is mounted somewhere else, as registration-keyed
history does. An address's `scope=both` history reads the pointer log's row by the address's
names: the names it held, and its current names whose binding is open at the publication,
under the read's relations. It keeps the restated row when the row's name is not one of them,
so an address that took the token after its registry was mounted somewhere else lists the
change once. A catalogue page's exact `total_count` reads the catalogue's names, so it counts
the rows the page lists. Raw
diagnostics returns both. Consumer visibility is applied before candidate evidence can
contribute an address anchor and again when rows are selected. Name and resource
anchors are constructed from readable bindings before row selection. Product
duplicate suppression then runs before cursor validation, summary calculation,
type filtering, keyset pagination, page-size limiting, or cursor construction,
so neither candidate admission nor the extra resource link can broaden, shorten,
or reorder a product page. Projection rows may supply readable names for result
decoration, but the API does not synthesize history from current state.
Name history's `include=child_registrations` selects its extra rows through
the historical [`child_registration_events`](#child-registration-events)
membership; the rows it returns are still normalized events.
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L89-L94 @ ens_v1@91c966f)

### Child registration events

`child_registration_events` lists, for each name, the normalized events that
are registrations of its direct children. It is historical membership, not a
current child list: one row per parent logical name and event identity, with
the event's chain position. Name history reads it for
[`include=child_registrations`](api-v1-routes.md#direct-child-registrations-includechild_registrations);
event payloads and public event IDs still come from `normalized_events`.

Project derives each row from one block event and the event's own name
surface. The surface's current `visibility_state` is the one input that can
change without a new event: a `recompute-flags` run can flip it, and the
Project redo that run stamps rebuilds the affected rows (see
[`deployment.md`](deployment.md)). The rules:

- The event is an activated, readable canonical `RegistrationGranted` (or
  `LabelRegistered`) row with a chain position and a logical name, and it is
  not a state-derived registrar surface snapshot, the one registration row
  product history already suppresses as a duplicate.
- The event's name surface is `active` and has at least two labels.
- The parent is the name one label up: its identity is the event's namespace
  and the namehash of the surface's label hashes without the first one. The
  parent's own surface is not consulted, so the row does not depend on when or
  whether the parent was surfaced. Serving requires the row's chain to equal
  the requested name's surface chain.
- Rows whose parent is `eth` or `base.eth` are not stored. Name history refuses
  the option for those two names, and every second-level registrar grant would
  otherwise be copied here.

The event's logical name is the one Interpret attributed when the event
happened, so the rule never borrows eligibility from current child or exact-name composition, the parent's current subregistry, or a current contract
address range. Rows therefore survive a child's release, the parent unlinking
or replacing its subregistry, and a registry moving under another parent: the
registry's earlier grants keep their earlier parent and its later grants get
the new one.

The family block writes memberships in its own publication transaction and journals
before-images under the existing `(parent_logical_name_id, event_identity)` key.
Release or a later subregistry change does not remove a membership. Undo removes
a dropped block's new memberships or restores their previous images; replay derives
the replacement block's memberships from its events. A full rebuild clears the
chain and replays retained events, including the existing surface visibility rule.
Rebuild ranges read their memberships together, then fold them through the same
block reducer. The history table and its parent-history index remain in use.

History cursors retain stable positions and follow the
[history walk](glossary.md#history-walk) contract across replacement
publications. Product history checks the reached pointer-chain family markers
in the same snapshot as resolver classification. Missing or rebuilding
publication maps to `409 stale`; it does not force every history page to retain
one exact family generation. Raw unbounded diagnostics remain available during
Interpret and Project redo through retained input evidence.

## Permissions

The composed permission set is resource-anchored and preserves subject, scope,
effective powers, provenance, and chain positions. The companion resource
summary distinguishes authoritative empty enumeration from unsupported or
partial permission support. Current non-wrapper summaries are partial because
registrar token and account approvals and resolver operators and delegates are
not indexed. ENSv2 registry operators are not stored per token. The reader
joins each approved `ens_v2_registry` approval to the
[registry entries](#ensv2-registry-entries) its owner currently holds in that
registry and serves the operator with the powers of the owner's own served
grant on the entry's current resource: no root grant, no grant the owner has
only as another owner's operator, and nothing once the publication's block
time reaches the entry's own expiry.

Interpret writes the same path-expiry release for an entry's own expiry and for
an ancestor's. The permission reader tells them apart by the registry entry. It
drops the rows of a released registration unless its resource is the current
one of a `registered` entry whose `expiry` is after the publication's block
time. A child whose ancestor expired therefore keeps its rows while its own
entry is live in the registry. Only the rows that a `WrapperRegistry` derives
from its parent entry need that entry to be `registered` and unexpired too.
(upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L669-L680 @ ens_v2_sepolia_20261207@2d1a5f27)
(upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/WrapperRegistry.sol:L240-L254 @ ens_v2_sepolia_20261207@2d1a5f27)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L622-L636 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L350-L352 @ ens_v2_sepolia_20261001@07e55a05)
A read bound to one ENSv2 registry token resource also serves the registry's
root grants as rows of that resource, under the same expiry rule. A
root holder of `can_transfer_admin` does not pass the transfer gate, which
checks that role only among the token owner's own roles on the token, and has
no ERC-1155 approval from it. The holder can revoke the role from an account
on a live token. In a `PermissionedRegistry`, or a `UserRegistry`, which
inherits the check, while any account holds it on the root the registry is not
emancipated, so `safeTransferFrom` of every token reverts; `unsafeTransfer`
skips that check. A `WrapperRegistry` overrides the check to always pass.
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/WrapperRegistry.sol:L220-L227 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/UserRegistry.sol:L25-L31 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/access-control/EnhancedAccessControl.sol:L454-L465 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L528-L543 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/access-control/EnhancedAccessControl.sol:L408-L417 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/access-control/EnhancedAccessControl.sol:L444-L451 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/libraries/RegistryRolesLib.sol:L65-L76 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L433-L438 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/erc1155/ERC1155Singleton.sol:L359-L364 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L185-L190 @ ens_v2_sepolia_20261001@07e55a05)
An expired registration lists no root holder, although a root `renew` holder
can still revive the entry; that holder is a row of the root resource.
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L243-L258 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L643-L654 @ ens_v2_sepolia_20261001@07e55a05)
The summary of an ENSv2 registry resource records whether an active manifest
declares its registry, by the rule a registry root read uses; a discovered
registry keeps the ENSv2 operator surface unlisted because its code may add
holders these joins do not see. NameWrapper summaries are partial for
a narrower reason described below: holders, operators, and per-token delegates
are rows, while parent control of a non-emancipated wrapped subname and resolver
operators/delegates are not. For a grant on an ENSv2 record-ID resolver, whose
resource is the keccak of a setter argument rather than a name
(upstream: .refs/ens_v2/contracts/src/resolver/PermissionedResolver.sol:L307-L338 @ ens_v2@a971bd64),
`scope_detail` also keeps the selector the interpreter decoded from that
argument (`resource_selector`) so reads can say which record the grant is
about — recognized by the selector's hash being the resource itself
(upstream: .refs/ens_v2/contracts/src/resolver/PermissionedResolver.sol:L336-L337 @ ens_v2@a971bd64),
which the node-keyed generation's named-resource selectors never satisfy:
`NamedTextResource` hashes the key alone and `NamedAddrResource` carries no
hash at all
(upstream: .refs/ens_v2_sepolia_20260629/contracts/src/resolver/PermissionedResolver.sol:L144-L153 @ ens_v2_sepolia_20260629@ccaeb58) (upstream: .refs/ens_v2_sepolia_20260629/contracts/src/resolver/PermissionedResolver.sol:L168-L172 @ ens_v2_sepolia_20260629@ccaeb58); the interpreter reads the argument under the union of the old and new
role bitmaps, and reads keep only the readings the row's effective powers
still hold. A grant whose argument was never observed keeps a plain scope.

`project_account_approval` separately folds `AccountPermissionChanged`
events from the [`standard_approval`
derivation](glossary.md#standard-approval-derivation) by chain, authority kind, authority contract,
owner, subject, and relation. It retains both active and revoked latest states;
`approved=true` carries `registry_control` for a registry and `wrapper_control`
for a NameWrapper, while `approved=false` carries no effective powers. An ENSv2
registry approval (`authority_kind=ens_v2_registry`) carries no effective power
in either state, because the operator's powers are the token owner's on each
token; `approved` alone carries the fact, and the permission reader joins these rows
to the registry's entry owners as described above. Project
retains account approvals once per account key; readers join registry and
NameWrapper operators as described below. Name composition carries the latest
[registry-owner binding](glossary.md#registry-owner-binding) onto the resource
selected for an ENSv1 or Basenames name. Registry-family owner observations are
first ranked by logical name or emitting resource to suppress detached history,
then mapped onto that selected resource and ranked again by output resource.
The separate resource that retains registry observations is bypassed by that
mapping. When the name has no eligible selected resource, or the event has
no logical name, the observation stays on its emitting resource. This remapping
never crosses onto an ENSv2 resource. A latest zero owner or an admitted registry-
or registrar-family `SurfaceUnbound` transition clears the binding. A registrar-
family `SurfaceBound` carries the registry owner and emitter-derived registry
contract remembered at transition time, not the registrar token owner, so the new
current authority receives the binding without attribution to the registrar
emitter; wrapper-family authority transitions remain outside this rule.

The serving read combines direct grant rows with effective
registry-operator rows; it does not persist account approvals once per
resource. An account row is effective only when it is approved, has
`authority_kind=registry` and `relation_kind=operator`, and its chain,
`authority_contract`, and owner equal the resource summary's binding chain,
`registry_contract`, and `registry_owner`. Both the account row and binding
must point to current canonical, safe, or finalized chain lineage, and the
resource summary must pass its ordinary current-lineage filter. The join uses
the emitter-derived registry contract address because one admitted address on
one chain identifies one contract instance across manifest epochs; the account
row retains `authority_contract_instance_id` as the corresponding admitted
instance evidence. A binding move to a different registry address therefore
isolates registry-contract generations and makes the old approval inapplicable. A retained
revocation (`approved=false`), a cleared binding, or orphaned account or binding
evidence is served as absence.

(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L108-L118 @ ens_v1@91c966f)
(upstream: .refs/basenames/src/L2/Registry.sol:L46-L52 @ basenames@1809bbc)
(upstream: .refs/basenames/src/L2/Registry.sol:L148-L158 @ basenames@1809bbc)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L42-L50 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/resolvers/PublicResolver.sol:L78-L103 @ ens_v1@91c966f)
(upstream: .refs/ens_v2/contracts/src/erc1155/ERC1155Singleton.sol:L70-L84 @ ens_v2@a971bd64)
(upstream: .refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L575-L592 @ ens_v2@a971bd64) Known
owner-derived rows remain available, but neither those rows nor a zero-row
summary is an authoritative permission enumeration. The current family reader
reports partial coverage for the documented absent surfaces; an empty row set
alone cannot establish full coverage.

A node's [registry-only resource](glossary.md#registry-only-resource) holds
`resource_control`, and `resolver_control` at the node's nonzero registry resolver, for
one account. That account is its holder: the owner the newest registry owner write named.
This holds whichever authority is selected for the name, because the registry lets that
owner or its operators write the record either way. So while a name is wrapped, the
NameWrapper holds the resource.

Each registry owner write revokes the old holder before it grants the new one. A zero owner
leaves no holder. A write that a live registrar lease takes over leaves no holder either,
and the lease gets the owner's grants instead, even when it names the current holder. A write
that a registration later in its transaction takes over keeps the holder when it names the
current holder, because it makes no row for the lease to take. So a registrant that registers
its lapsed name again directly keeps the resource beside its lease. The admitted Graveyard
is a burned record, so a write naming it grants it nothing. A registry resolver change moves
the holder's `resolver_control` to the new resolver.

Each row on the resource keeps its retained state under its subject, its scope kind and its
resolver. A restore reads the newest row of each and rebuilds the same holder. A restore
that finds two live holders, or `resolver_control` outside the holder, fails.

A contract registrant can hand its name on in the registration's own transaction: it
transfers the token, which makes it the holder, and then writes the record to the new owner,
which the lease takes over and so ends it. On Sepolia the numeric `NameRegistered`
reconciles its whole transaction and drops the registrant's rows at the registry writes it
treats as setup. It keeps a revoke that ends a grant it keeps, so the reconciled rows hold
the holder the first pass committed and a block replay rebuilds it.
(upstream: .refs/ens_v1/contracts/ethregistrar/ETHRegistrarController.sol:L287-L292 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L42-L49 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L16-L21 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L63-L69 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L75-L84 @ ens_v1@91c966f)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/migration/Graveyard.sol:L20-L23 @ ens_v2_sepolia_20261001@07e55a05)

When a registrar `Transfer` changes ENSv1 or Basenames authority between a
registrar resource and a registry-only resource, `resource_control` and
`resolver_control` at the node's nonzero resolver are revoked from the retiring
registry-only resource's holder. When the registry-only resource becomes active, they are
granted to its registry owner, unless that owner already holds them. A lapsed lease that
hands the name back to its registry-only authority does the same at the release. An
unchanged authority emits no additional registry-only balancing rows. Ordinary token-holder
permission rows remain unchanged.
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L86-L95 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L171-L175 @ ens_v1@91c966f)
(upstream: .refs/basenames/src/L2/Registry.sol:L46-L52 @ basenames@1809bbc)
(upstream: .refs/basenames/src/L2/Registry.sol:L132-L134 @ basenames@1809bbc)
(upstream: .refs/basenames/src/L2/BaseRegistrar.sol:L321-L329 @ basenames@1809bbc)

A registrar-token transfer can leave the original account as registry owner.
When that boundary selects a registry-only resource, the adapter carries
`registry_owner` on its `AuthorityEpochChanged` observation only if retained
registry getter evidence is nonzero and matches the selected authority owner.
The same retained evidence supplies the registry contract. This is retained
registry state, not an owner-change argument from the registrar `Transfer` log.
Missing, zero, inconsistent or unmasked owner evidence contributes no value;
a selected wrapper or registrar authority does not qualify. Project consumes
this value through its existing owner fold without changing resource selection.
A later registrar token transfer that leaves the registry-only authority selected
emits no new epoch, so the retained `registry_owner` stays the served registry owner; that
transfer can update the registrar holder while leaving registry control unchanged. The Basenames registrar behaves
the same way: its token transfer is the inherited ERC-721 ownership write, and it
writes the registry owner only from `reclaim` and registration.
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L171-L175 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L17-L20 @ ens_v1@91c966f)
(upstream: .refs/basenames/src/L2/Registry.sol:L49-L52 @ basenames@1809bbc)
(upstream: .refs/basenames/src/L2/BaseRegistrar.sol:L24 @ basenames@1809bbc)
(upstream: .refs/basenames/lib/solady/src/tokens/ERC721.sol:L744-L745 @ basenames@1809bbc)
(upstream: .refs/basenames/src/L2/BaseRegistrar.sol:L327-L329 @ basenames@1809bbc)
(upstream: .refs/basenames/src/L2/BaseRegistrar.sol:L421-L423 @ basenames@1809bbc)

This transfer-only observation does not apply to release. A release that restores
a retained direct-registry authority carries that authority's owner. A genuinely
ownerless release epoch still clears served registry ownership. Event kinds,
identity anchors,
canonicality and bindings are unchanged. The payload change alters the generated
interpreter content hash. Existing events need full-history Interpret redo,
then stamped Project redo, before deploying the matching API as required by
[the deployment contract](deployment.md). A Project-only rebuild cannot supply
the missing event value.

The owner fold reads an epoch's owner only when the epoch states one. An
`AuthorityEpochChanged` whose after-state carries no `owner`, `registry_owner` or
`owner_word_unmasked` field, as a registrar grant's or token transfer's, says nothing about the
registry owner and leaves the fold as the earlier facts set it; an explicit null owner, as a
release's, still clears. A registrar-authority `SurfaceBound` records as its bound owner the
registry owner the registrar adapter read from retained registry state (`owner_getter`), and the
fold reads that bound owner for every admitted, non-state-derived registrar binding of the
selected resource. So a registry `Transfer` that opened a registry-only binding, whose
`AuthorityTransferred` sits on the registry-only resource and is no longer admitted once a
registrar token transfer binds the lease again, still decides the registry owner served.

For an ENSv1 or Basenames name whose selected binding is not a NameWrapper authority, one rule
decides the served registry owner: the node's newest registry `NewOwner` or `Transfer` in
canonical order, from `project_registry_owner_event` and whatever resource the adapter anchored
it on, wins over every older owner fact. Only a registry write sets `owner(node)`. Every other
owner fact of such a name either restates one (a binding's bound owner, a registrar transfer's
retained registry owner, a registry-only or boundary epoch's owner, `NameUnwrapped`'s raw
controller argument) or clears it (a release's explicit null owner), so a newer fact overrides
the newest write only when it is such a clear. This covers a zero-equivalent write while the
lease stays selected, which the adapter anchors on the registry's read-anchor resource and the
admission does not hold, whatever came between it and the older fact. A NameWrapper-selected
name keeps the fold, because the owner it serves is the wrapped token's holder while the
registry names the NameWrapper: its NameWrapper epochs and every admitted NameWrapper
`TokenControlTransferred` (a `TransferSingle` or `TransferBatch` of the wrapped token) set it,
and a registrar ERC721 transfer does not, since the NameWrapper holds that token while the name
is wrapped. Past its NameWrapper expiry, a wrapped name whose `PARENT_CANNOT_CONTROL` fuse is
burned (an emancipated or locked name, such as an emancipated subname) has no owner in the
NameWrapper, so `control.registry_owner` is `null` there, like `control.registrant`. A wrapped name
whose expiry passes without that fuse keeps its token holder as the owner. ENSv2 names keep their
own fold.
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L843-L856 @ ens_v1@91c966f)

A NameWrapper authority stays selected only while the NameWrapper holds the node's registry
record. A current-registry `NewOwner` or `Transfer` naming any other owner ends it, as a parent
owner's `setSubnodeOwner` over a wrapped child does without the NameWrapper's consent: the name
falls back to its registry-only authority, or to a live registrar lease its new owner holds,
starting a new [authority epoch](glossary.md#authority-epoch), or, for a zero owner, keeps no
authority; later transfers of the old token, or fuses its holder sets with `setFuses`, which
checks only the token owner, change nothing. Two writes keep it. The NameWrapper's own unwrap
writes the new controller, including a zero or registry-self controller, just before the
`NameUnwrapped` that releases the authority; the adapter recognizes it as the last registry
write for the node ahead of a `NameUnwrapped` for the node from the admitted NameWrapper in the
same transaction. A write naming the admitted NameWrapper itself, which `setRecord` and
`setSubnodeRecord` over a wrapped child make before moving the token, leaves the name wrapped.
A write back to the NameWrapper after the authority ended does not reopen it until the next
`NameWrapped` ([known divergences](upstream.md#known-divergences)).
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L75-L84 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L1076-L1079 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L1022-L1031 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L612-L629 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L637-L660 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L421-L435 @ ens_v1@91c966f)

A registry owner write is read as the registry getter's view, `owner(node)`: the event's
`owner_getter`, which is zero for a literal zero and, on a registry whose getter maps its own
address to zero, for that address (`owner_getter_reason` `registry_self`), such as a `reclaim` or
an `unwrapETH2LD` to the registry itself; none when the owner word is unmasked; and the reported
`registry_owner` or `owner` only for a payload written before the getter was recorded. The raw
owner an epoch restates never decides the owner of a name the rule above covers.

A registry record the admitted Graveyard holds is burned and names no owner. The Graveyard
claims a lapsed `.eth` name and clears a subname of a name it holds by making itself the node's
registry owner, so the registry adapter marks a current-registry `NewOwner` or `Transfer` naming
the Graveyard of the migration manifest (same chain and namespace, at or after its declared
start block) with `owner_getter_reason` `graveyard`. Its owner word and getter stay as the chain
wrote them. Every served read then gives that node no owner: the control owner is none, as
for an unmasked word; the `owner_required` fallback serves none instead of failing; and the
subnames route serves no owner, unlike an unmasked word, whose low 20 bytes stay the display
owner, so a cleared subname with no name row is not listed. The record
decides even when the name is NameWrapper-selected: a subname wrapped without
`PARENT_CANNOT_CONTROL` keeps a live, transferable NameWrapper token after the Graveyard clears its
record, and the owner fold lets the Graveyard-held write win over every later NameWrapper token
transfer, single or batch, so no owner is served again until a newer registry write. The address
relations read the same write as naming no controller: the `AuthorityTransferred`, and the
`resource_control` grant or registry-only binding its own log restates it with, set the zero
controller, which is never listed, so a cleared subname or claimed name with a surface is not
listed under the Graveyard in `GET /v1/addresses/{address}/names`. The Graveyard's address is not
masked: its other relations, such as a live token sent to it, are unchanged. This is
not the zero owner of `registry_self`, and it does not make the registry ownerless. Like any
other registry write naming an owner other than the NameWrapper, the Graveyard's write also
ends a wrapped subname's NameWrapper authority (above), so a surviving token sent to the
Graveyard afterwards does not list the subname under it. Only the
admitted Graveyard counts; the Graveyards of superseded Sepolia deployments are not declared
and their records are served as the chain holds them. A token holder that sends a live `.eth`
token to the Graveyard keeps the lease running, since the name cannot be registered again
before its expiry and grace period, so that registration is served as the chain holds it, the
Graveyard as its `owner`, until it lapses.
(upstream: .refs/ens_v2_sepolia_20260916/contracts/src/migration/Graveyard.sol:L142-L172 @ ens_v2_sepolia_20260916@366de741)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L101-L104 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L347-L374 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/ERC1155Fuse.sol:L281-L303 @ ens_v1@91c966f)

The Graveyard's record also ends the name's ENSv1 registration. The lifecycle composition
(`crates/storage/src/families/control/lifecycle/graveyard.rs`) runs after the registration
schedule. For a name on the `ens_v1` arm whose node's newest current-registry
`AuthorityTransferred` carries `owner_getter_reason` `graveyard`, it serves
`lifecycle_status` and `status` `released`, a null expiry with `expires_at_reason` `released`,
no grace deadline, no `ens_v1_expiry`, no registrant and no control owner, registry owner or
expiry. Its `lapsed_registration` names the holder before the Graveyard took control, with
`released_at` the block time of the Graveyard's registry write that began that control and
`release_kind` `expired`.

Both come from one pass over the name's custody events in (block, transaction, log) order: its
current-registry owner writes, its NameWrapper mints and transfers on every wrapped resource of
the name, and, for a `.eth` second-level name, its BaseRegistrar grants and transfers. The pass
tracks who controls the record:

- a registry owner other than the NameWrapper controls it;
- while the NameWrapper owns the record and its wrap is live, the wrapped token's holder does;
- no one does when the record is zero, or when the NameWrapper owns it with no live wrap.

A registry write naming anyone but the NameWrapper ends the wrap. A write naming the NameWrapper
is one wrap step with the mint that follows it in the same transaction, with only BaseRegistrar
rows between, since every mint path writes the record to the NameWrapper first. A registry
`NewOwner` of the node between them, which Interpret keeps as a `SubregistryChanged` even when
it names the NameWrapper again, is the mint's own write, and the earlier write is bare. Without
such a mint it is a bare write, and no one controls the record from it on. Interpret records no write
that names the record's current owner, so a mint on a record the NameWrapper already owns comes
with no write, and a transfer of a live wrap needs none. A BaseRegistrar token move controls
nothing until a `reclaim` writes the record.

The Graveyard's control runs while it controls the record, directly or as the wrapped token's
holder: a repeated `clear`, a BaseRegistrar move, a wrap minted to it and a wrapped token sent
to it keep it. Any other controller ends it, even inside one transaction. `released_at` is the
run's first Graveyard registry write. The lapsed holder is the controller just before the run,
or none when no one controlled the record then. When someone did, a `.eth` second-level name
names its lease's holder at that moment instead, the holder it served before. That is the
BaseRegistrar token's holder. While the NameWrapper holds the token it is the live wrapped
token's holder, unless that is the Graveyard, and otherwise the token's holder before the wrap:
a wrap moves the token into custody and does not change who holds the lease. A write that ends
the wrap while the NameWrapper still holds the token (`unwrapETH2LD` writes the record first)
makes the wrapped token's last holder the lease's holder.

The release itself needs only the registry write. The claim's sentinel `NameRegistered` stays
the unretained historical cleanup row (`graveyard_cleanup`), never a lease. It applies to a
claimed `.eth` second-level name and to a cleared subname alike. A name on the `ens_v2` arm is not read by it: a label
registered in ENSv2, before or after the claim, and a migrated name, whose ENSv1 record the
migration hands to the Graveyard, are served by their ENSv2 registration. The stored name
summary takes `registration_status` `released` and no finite expiry from the composed row, so
the expiry listing needs no rule of its own. The subnames route already leaves such a child out,
since its record names no owner (above).
(upstream: .refs/ens_v2_mainnet_20261002/contracts/src/migration/Graveyard.sol:L142-L172 @ ens_v2_mainnet_20261002@4f47cbcc)
(upstream: .refs/ens_v2_mainnet_20261002/contracts/src/migration/Graveyard.sol:L186-L201 @ ens_v2_mainnet_20261002@4f47cbcc)

An `active` ENSv1 or Basenames registration whose authority is its registrar lease or its
registry record always serves a registry owner, because the registry answers `owner(node)` for
every node. The test is the registration's status and authority kind; it does not look at a
wrapper, so a wrapped name whose registration authority is the registrar is included. When the fold finds no owner fact, or its latest fact cleared the owner, the
served registry owner is the node's latest registry `AuthorityTransferred` kept in
`project_registry_owner_event` (none when its owner word is unmasked or the admitted Graveyard
holds the record), or the zero address when
the registry holds no record of the node. A node with a registry record but no owner the
families kept is a data-integrity failure: Project does not publish the block, like any other
integrity failure. A rebuild range composes its names at the range's last block, so there the
check applies to what that block serves, not to each block inside the range.
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L60-L84 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L123-L131 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L171-L175 @ ens_v1@91c966f)

When a state-derived ENSv2 path-expiry release remains the resource's terminal
lifecycle event and retires effective permission rows, the resource summary
keeps the selected registration-authority event's provenance unchanged.
Separate `expiry_retirement_*` fields identify the release event, its source
manifest and source family, its manifest version, and its
block/transaction/log position. A later ENSv2 grant or reservation removes
these fields. A later `RegistrationRenewed` removes them when
`revived_from_expiry=true` and a preceding state-derived path-expiry release
belongs to the same `resource_id`. Whether the release named a surface does not
participate: a same-resource renewal revives retained grants even while another
token remains the current holder of that name. Unregistering an owned entry and
later registering it use a new versioned resource, so a renewal on that new
resource cannot match the old resource's release or grants. Registering a
non-expired owner-zero reservation does not enter the owner-burn branch, so
neither version counter advances. ENSv2 constructs the permission resource from
`eacVersionId`, so the registration reuses the reservation's resource ID.
(upstream: .refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L29-L34
@ ens_v2@a971bd64) (upstream:
.refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L428-L471 @
ens_v2@a971bd64) (upstream:
.refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L632-L645 @
ens_v2@a971bd64)
This is the
resource-lifecycle form of the [ENSv2 expired-role projection
narrowing](upstream.md#known-divergences). The retirement citation therefore
explains why the rows are absent without
rewriting which event established authority.

For ENSv1 NameWrapper resources the interpreter emits the holder grant itself.
`NameWrapped` grants the wrapped owner `resource_control`, `set_resolver`,
`set_ttl`, `create_subnames`, `transfer`, `unwrap`, `burn_fuses`, `approve`,
`extend_subname_expiry`, and `extend_expiry` on the resource scope and
`resolver_control` on the linked resolver; `TransferSingle` and `TransferBatch`
revoke that set from the previous holder and grant it to the new one; a burn to
the zero address revokes it and records the burn, so the `NameUnwrapped` that
follows every burn other than the un-admitted upgrade path emits no second
revocation, while an upgraded name still leaves no live holder row. Fuse state alone still manufactures
no grant; Project masks each row with the current lifecycle and
[expiry-effective](glossary.md#expiry-effective-namewrapper-fuse-word) fuse
word: `resource_control` clears on a `locked` position, `burn_fuses` is present
only while `PARENT_CANNOT_CONTROL` is burnt (until then `_canFusesBeBurned`
rejects every owner-controlled burn and the holder cannot burn that
parent-controlled bit), and `extend_expiry` is present only while
`CAN_EXTEND_EXPIRY` is burnt.
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L421-L437 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L443-L470 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L1058-L1068 @ ens_v1@91c966f)
Returned permission rows join the same wrapper lifecycle and fuse summary as
exact-name reads.
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L878-L902 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L1022-L1031 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L483-L509 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/ERC1155Fuse.sol:L269-L278 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/ERC1155Fuse.sol:L283-L299 @ ens_v1@91c966f)

The per-token delegate comes from NameWrapper `Approval`: the approved address
receives `extend_subname_expiry` on the resource scope, an approval to the zero
address revokes it, and the interpreter tracks the current delegate so it can
revoke the row without an event when a transfer clears the approval
(`CANNOT_APPROVE` unburnt, evaluated on the expiry-cleared fuse word) or a burn
clears it unconditionally. The transfer revocation is emitted even when the
delegate is the transfer recipient, so a restored interpreter that rebuilt the
delegate from those rows replays identically, and it is emitted before the
holder rows of the same log: Project folds permission rows by
`(resource, subject, scope)` and keeps the newest in canonical event order, so when the recipient is the delegate its holder grant
(the later row) wins over the empty token-approval revocation. An approval that
survives a transfer because `CANNOT_APPROVE` is burnt keeps its row, and when
that retained delegate is the outgoing holder the interpreter re-emits its
token-approval grant after the holder revocation, because `getApproved` still
names it and `canExtendSubnames` still admits it; without the re-emission the
empty holder revocation would be its newest row and the fold would drop it.
Every token-approval row of a name and subject, whether from an `Approval` log
or from the event-less clear on transfer or burn, shares one
[interpreter state key](glossary.md#interpreter-state-key), so a resumed
interpreter that keeps only the newest row per key restores the clear that
followed a grant and replays the same rows as the first pass.
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L108-L121 @ ens_v1@91c966f) The delegate's only power is the
`getApproved` branch of `canExtendSubnames`; transfers and `approve` itself
accept only the holder and its operators.
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L109-L136 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L228-L238 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L837-L840 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/ERC1155Fuse.sol:L37-L47 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/ERC1155Fuse.sol:L137-L150 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/ERC1155Fuse.sol:L275 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/ERC1155Fuse.sol:L375-L378 @ ens_v1@91c966f)

A registry owner write that ends a NameWrapper authority, such as the parent's
`setSubnodeOwner` to a new owner or to zero, or the admitted Graveyard's clear,
also revokes the delegate without an event, at that write's log and before the
holder's revocation. NameWrapper keeps the approval on chain until the old token
moves or burns, or the holder approves again, but those logs no longer reach the
ended authority, so without this revocation the delegate would keep its row (see
[upstream divergences](upstream.md#known-divergences)). A registry write that
keeps the NameWrapper authority, such as a write naming the NameWrapper or the
NameWrapper's own unwrap, revokes nothing there.
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L837-L840 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/ERC1155Fuse.sol:L269-L275 @ ens_v1@91c966f)

The revocation is a registry-family row that names the admitted NameWrapper as
its authority contract, so it has the grant's state scope. Its interpreter state
key carries the registry family, so a resumed interpreter keeps it next to the
newest NameWrapper row of that subject. Prior rows restore in chain order, so
the revocation still follows the grant, and a later grant to another address
survives it.

Owner-wide operators come from NameWrapper `ApprovalForAll`, normalized like
registry operators into `project_account_approval` with
`authority_kind=wrapper` and `wrapper_control`. For these operators,
the reader joins wrapper holder rows to approved account rows whose owner is
that holder and whose authority contract is the same NameWrapper. It composes
one operator row per scope with the holder's masked powers and
`grant_source.relation_kind=operator`, which the permission reads serve with
`grant_relation=operator`. An operator who is also the token
delegate keeps the operator set. The join uses one publication snapshot, so
approval changes need no persisted per-resource fan-out. `canModifyName` and
the ERC-1155-fuse approval and transfer checks authorize an operator as the holder.
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L214-L222 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/ERC1155Fuse.sol:L105-L117 @ ens_v1@91c966f)

The resource summary classifies a NameWrapper resource `unsupported` with
`wrapper_parent_and_resolver_delegation_not_projected`, which readers map to
partial coverage: the parent of a non-emancipated wrapped subname can still
replace its owner, fuses, and expiry through `setSubnodeOwner`,
`setSubnodeRecord`, and `setChildFuses`, and resolver operator/delegate
approvals are not enumerated as rows.
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L517 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L565 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L596 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/resolvers/PublicResolver.sol:L78-L103 @ ens_v1@91c966f)

The summary also carries `resource_restrictions`, the
[resource restrictions](glossary.md#resource-restrictions) block the API
serves as `restrictions`. For a NameWrapper resource whose wrapper fields
would be served it is `{kind: ens_v1_wrapper, wrapper_state, fuses,
expiry_seconds}` with the expiry-effective fuse word at the target timestamp,
and it is omitted once the newest wrapper lifecycle evidence on the resource is
a close rather than an open: opens are the `NameWrapped` token transfer and any
resource-scope holder grant, closes are the `NameUnwrapped`
`AuthorityEpochChanged`/`SurfaceUnbound` rows and any resource-scope holder
revocation without a following grant, which covers the `.eth` 2LD unwrap whose
epoch row lands on the reactivated registrar resource and the un-admitted
`upgrade()` burn that emits no `NameUnwrapped`; for an ENSv2 registry resource it is
`{kind: ens_v2_registry, locked_roles}`, where `locked_roles` lists
`unregister`, `renew`, `set_subregistry`, `set_resolver`, and `transfer` whose
admin role no current row on the resource or its registry root carries, because
only a held admin role can grant or revoke that role and the registration
cannot re-grant an admin role; `transfer` is listed when no current row on the
resource itself carries `can_transfer_admin`, because a transfer checks that
role on the token alone and ignores the root; it is `NULL` for every other
resource. The registry root is resource 0 of the
registry contract instance that the resource's own events name, counted only
when its identity row is readable. Current resource and registry-root admin
aggregates are read in the same family snapshot. A root permission change therefore affects
`locked_roles` without rewriting every registration.
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/access-control/EnhancedAccessControl.sol:L428-L435 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/access-control/EnhancedAccessControl.sol:L463-L465 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/access-control/EnhancedAccessControl.sol:L54 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L536-L539 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L606-L618 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/libraries/RegistryRolesLib.sol:L24-L45 @ ens_v2_sepolia_20261001@07e55a05)
For ENSv2, permissions remain keyed by the
upstream resource linked to bigname `resource_id`, not by token ID.[^v2-iperm-l57][^v2-pr-l261][^v2-pr-l351]

Unknown or inconsistent typed summary combinations are a storage error. A
persisted unsupported reason that a reader does not recognize maps to partial
unknown support rather than wrapper support or an internal server error.

## Resolver and records

### Records shared through resolver links

For the [record-ID resolver generation](architecture.md), Project selects the
latest canonical link for each materialized name and emitting resolver, falling
back to the resolver's zero-node link only when the exact link is absent or zero.
It then ranks updates within the selected record ID by selector. Relinking does
not discard values written before the link, and an explicit empty value cannot
fall back to a previous link or to a different record. The latest link selection
and value event both contribute provenance. No unknown name acquires a serving
row solely because its resolver emitted a link.

Name history retains shared-record writes after an exact link, default link, or
resolver pointer changes. Project reconstructs the effective exact/default record
selection within each retained resolver-pointer interval. Each selected record
contributes writes before that selection ends, including writes made before the
link; writes made only after the name stopped selecting that record are excluded.
Current record values still use only the latest selection. Historical attribution
and its selecting link IDs remain in `provenance.attributed_event_ids` wherever a
reader fills that field (serving reads leave it out, `docs/storage.md`), so removing
a link or write during redo rebuilds its former consumers. Link IDs are rebuild
dependencies; they do not add a new public history event type. Exact links and
the zero-node fallback select persistent record storage.
(upstream: .refs/ens_v2_sepolia_20260903/contracts/src/resolver/PermissionedResolver.sol:L363 @ ens_v2_sepolia_20260903@5da83f6a)
(upstream: .refs/ens_v2_sepolia_20260903/contracts/src/resolver/PermissionedResolver.sol:L381 @ ens_v2_sepolia_20260903@5da83f6a)

Link, pointer and shared-record updates change their own family keys. Current
inventory composition joins the selected keys in one publication snapshot;
redo restores their before-images and replays replacement input. Historical
attribution reads retained normalized pointer and link intervals, so a retired
current link does not erase the name's earlier history.

Resolver overview reads `project_resolver_classification`. Bound names,
links and permissions are separate collections composed from current families;
there are no stored sampled section summaries, digests or summary-version
carry-forward rows. Record links apply only to the admitted record-ID resolver
generation. Each `Linked` overwrites a node's record ID, and the zero-node link
can supply the default for an unlinked name.
(upstream: .refs/ens_v2/contracts/src/resolver/interfaces/IRecordResolver.sol:L32-L38 @ ens_v2@a971bd64)
(upstream: .refs/ens_v2/contracts/src/resolver/PermissionedResolver.sol:L97-L100 @ ens_v2@a971bd64)
(upstream: .refs/ens_v2/contracts/src/resolver/PermissionedResolver.sol:L363-L367 @ ens_v2@a971bd64)
(upstream: .refs/ens_v2/contracts/src/resolver/PermissionedResolver.sol:L379-L386 @ ens_v2@a971bd64)

The resolver classification's `unsupported_reason` for an ENSv2 resolver (and the
`coverage.unsupported_reason` copied onto its record inventory) uses a closed
vocabulary: `resolver_not_declared` when an exact `public_resolver_v2`
declaration is required and absent (also the ENSv1 and Basenames reason for an
undeclared address, which includes an address both protocols name that no
declaration or ENSv2 `Upgraded` identifies, as
[architecture.md § Discovery graph](architecture.md#discovery-graph) files it
under ENSv1); `resolver_implementation_unknown` when a discovered proxy
has no canonical `Upgraded` observation — neither an ERC-1967 `Upgraded` log
nor a factory announcement — so its implementation is unknown;
`resolver_implementation_not_declared` when the latest observation names an
implementation outside the active manifest's `resolver_implementations`;
`composite_resolver_not_projected` for a declared ENSV2Resolver, which stores no
records and forwards each name to another resolver
([manifests.md § ENSV2Resolver declaration](manifests.md#ensv2resolver-declaration)); and
`resolver_binding_enumeration_not_projected` on the binding summary of a
supported resolver whose family does not project binding enumeration.

The resolver-anchored records route
([`api-v1-routes.md`](api-v1-routes.md), `GET /v1/resolvers/{chain_id}/{address}/records`)
reads the same record families by resolver and node, without a resource's
resolver pointer. The families keep every admitted write of a resolver for a
node, whatever the registry points at. The read builds a stand-in pointer from
the requested resolver and node. It then selects records as the resource-keyed
read does for one pointer: the same partitions, record links, record version
boundary, winner per key and assembled row. A declared ENSv1 mirror resolver
takes the same ENSv1 registry walk. The read adds no family and no stored row.


### An ENSv1 name serves the resolver its registry record holds

An ENSv1 client reads a name's resolver from the ENSv1 registry at read time
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L137-L141 @ ens_v1@91c966f).
Project keeps that value per node in `project_registry_pointer`, from every
admitted ENSv1 registry, registrar and NameWrapper `ResolverChanged`, whatever
resource the event carries. `project_resource_pointer` keeps a resource's
pointer only from the events that carry that resource, so the two can disagree
when the registry's resolver changes on another resource of the same node.

When a name's pointer on its selected resource is an ENSv1 pointer, the served
`resolver` and the record inventory are read through the node's registry pointer
whenever the two name different resolvers. Only a name whose selected authority
arm is `ens_v1` (`authority` `ens_v1` or `ens_v0`) selects a resource with an
ENSv1 pointer. A cleared registry pointer clears both. `ens_v1.resolver` and
`resolver` then agree whenever both are present.

The same holds when the selected resource carries no pointer of its own. The
registry's `NewResolver` can land on another resource of the node, such as a
legacy `.eth` name's BaseRegistrar lease while the name selects its
[registry-only resource](glossary.md#registry-only-resource), or the reverse. It
can also carry no name, when Interpret did not yet know the name. A name whose
selected authority arm is `ens_v1`, that selects a resource and admits its
pointers, then serves the node's registry pointer as its `resolver`. Its record
inventory serves that resolver's records for the node through a stand-in pointer
built from the registry pointer, as the resolver-anchored records route does. A
name its authority withholds, such as a released tombstone, composes the
`resolver` it composed before, with no address and no latest event. A name the
resolution path withholds still serves no resolver or records. The public routes
serve a released ENSv1 name nothing new, but the records diagnostic
(`/v1/diagnostics/names/{name}/records`) exposes retained state, so it can show
such a name's registry resolver records through the stand-in. A cleared registry
pointer composes a null `resolver` whose latest event is the clear. A node with
no registry pointer composes a null `resolver` with no latest event. A name that
selects no resource, such as the ownerless registry profile, is unchanged.

The inventory records the node as one of its inputs, so a later registry pointer
write recomposes it. The
inverse address read (`relation=resolves_to`) also finds such a name through the
node's registry pointer: an address the registry pointer's resolver holds for the
node, in a node record, in a record written under the name at another node, or in
a linked record, reaches the node's ENSv1 resource pointers and the resources the
node's `ens_v1` binding candidates select. A record written
under no name, such as one written before Interpret surfaced the name, and a
linked record, which has no name, reach them in each
namespace the request spans, which is every servable namespace when the request
names none. The resource pointer still decides history attribution, and an ENSv2
pointer at the ENSv1 mirror keeps its registry walk. Basenames keeps no registry
pointer per node, so a Basenames name serves its resource pointer.

The composed record inventory records the selectors observed under a resource's
latest retained linked resolver event whose name has a readable canonical
surface at the selected publication, with fallback to an earlier linked event when a
later event's name lacks such a surface. A selected zero-address resolver
suppresses inventory rather than falling back to an older nonzero event. It
remains resource-keyed when a registry-only name loses control: an event-linked nonzero registry
resolver may keep that resource reachable through `serving_resource_id` while the
control resource and binding stay null. This evidence is derived entirely from normalized events;
Project and API serving perform no live registry or resolver read. It
also records the selected resolver's record boundary, explicit gaps,
unsupported families, and any retained indexed values.
`provenance.record_event_ids` lists the current write of every selected record
key in every family, ABI writes included even though ABI records are neither
selectors nor entries, followed by the selecting link ids that
`provenance.record_link_event_ids` also lists. The records and lookup routes
read a name's ABI content types back from those ids
([`api-v1-routes.md`](api-v1-routes.md), `GET /v1/names/{name}/records`), so
limiting that list to the served families would silently drop them. Those
routes use `abi_observation_classification` captured with the inventory's
source family and role in the same family snapshot. They do not reclassify the
resolver from a newer live publication after inventory capture. Selected ABI
event IDs must still resolve to canonical, retained evidence at the captured
positions; missing evidence is `abi_observations_stale`. A concurrent family
reset cannot turn that captured admitted classification into an unsupported
answer. The record event need
not carry that resource: The reader normally joins its `logical_name_id` and
emitting resolver to the pointer without restricting either event's source
family. An `ens_v1_resolver_l1` event whose `logical_name_id` is null may join
when the selected pointer's source family is `ens_v1_registry_l1`,
`ens_v1_registrar_l1`, or `ens_v1_wrapper_l1`, and only through the same chain,
the surface namehash equal to its retained node, and the pointer address equal
to its emitting resolver. A selected `ens_v2_registry_l1` or `ens_v2_root_l1`
pointer may also join when its target resolver's final classification is
supported `ens_v1_resolver_l1` from an applicable exact declaration and the
classifying manifest's namespace matches the pointer's namespace. The family reader applies the same guarded exception. Every `RecordChanged` or
`RecordVersionChanged` event that joins without a logical name of its own is
listed in the row's `provenance.attributed_event_ids`, whether or not it is
the current value for its record key, when the reader fills that field; the
serving reads leave it out (`docs/storage.md`). `registration`- and `both`-scope name
history list the same node-keyed writes by evaluating this attribution from the
pointer evidence at or below the read's published block (`docs/storage.md`); a
Project test checks that the two agree at the current publication. Retracted events leave the readable attribution set. Attribution spans every resolver
pointer the resource has selected, not only the current one: each pointer
attributes the node-keyed writes on its resolver at chain positions before the
pointer that superseded it, and the latest pointer is open-ended. A write is
therefore attributed exactly when it was visible to the name at some point,
because resolver storage persists and ENSv1 reads it at read time; a write on a
resolver the name never selected, or made only after the name left that resolver
for good, stays unattributed. Value selection does not widen with it: records,
versions, resets, and `unsupported_reason`s are still selected only through the
latest non-zero pointer, an ENSv1 pointer read through the node's registry
pointer as above. When the selected pointer is a clear, the registration
has no pointer to serve records through; historical attribution remains available
independently: the boundary anchors on the clearing `ResolverChanged`, `support_status`
is `unsupported` with `resolver_pointer_cleared`, there are no selectors, no
entries, and no `resolver_address`, and `provenance.record_serving` is `false` so
every record-serving read excludes the row and a cleared name answers exactly as
it does with no row at all. Only history needs its
attribution, which history evaluates from the pointer evidence itself (`docs/storage.md`). A `basenames_base_resolver` event
with no logical-name attribution may join only when the selected pointer is
`basenames_base_registry`, with the same chain, node-to-namehash, and resolver
emitter match. Basenames keeps the current resolver by node, permits its
registrar controller and reverse registrar to write independently of the node
owner, and stores text by record version, node, and key.
(upstream: .refs/basenames/src/L2/Registry.sol:L173-L180 @ basenames@1809bbc)
(upstream: .refs/basenames/src/L2/L2Resolver.sol:L193-L199 @ basenames@1809bbc)
(upstream: .refs/basenames/lib/ens-contracts/contracts/resolvers/ResolverBase.sol:L7-L24 @ basenames@1809bbc)
(upstream: .refs/basenames/lib/ens-contracts/contracts/resolvers/profiles/TextResolver.sol:L7-L36 @ basenames@1809bbc)
Pointer position is
not a write-time lower bound: selecting a resolver exposes its retained
pre-pointer writes, switching away hides them,
and switching back restores them. The latest `RecordVersionChanged` from that
resolver remains the boundary, and records must be strictly later than it. This
follows the registry resolver lookup
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L137 @ ens_v1@91c966f)
and the resolver's version-, node-, and key-scoped text storage
(upstream: .refs/ens_v1/contracts/resolvers/profiles/TextResolver.sol:L28 @ ens_v1@91c966f).
When the first active ENSv1 [name surface](glossary.md#surface-name-surface) is
materialized, Interpret links the latest replayed nonzero registry resolver to
the current registry-only authority resource. If getter-visible registry
ownership is explicitly zero, Interpret instead links that resolver to the
retained registry [serving resource](glossary.md#serving-resource) without
creating control. A latest zero-address
resolver selection suppresses this materialization pointer rather than reviving
an older nonzero selection. The original raw-derived normalized row remains
immutable; the linked pointer is an additive
[state-derived normalized event](glossary.md#state-derived-normalized-event) at
the raw event that first materializes the active surface. A wrapper-provided
surface links the retained registry read resource without binding that dormant
registry resource while wrapper control remains current. Same-transaction
registration reconciliation leaves that registry-read pointer on the dormant
registry resource rather than retargeting it to registrar control. A registry row
that is already on the wrapper resource bound by an earlier `NameWrapped` for
the same node in the registration transaction, such as the resolver write
`registerAndWrapETH2LD` makes after wrapping, stays on that wrapper resource,
the one the name is served from. Its registry-read copy follows the ordinary
registration reconciliation rules, and a registry write that comes after a
later ownership write in the same transaction is reconciled as before. Replay
orders registry resolver writes by their raw position, block then transaction
then log, because stored rows from one block come back in no fixed order. A
later raw write always replaces the pointer, wherever its rows were reconciled,
and an earlier write restored after it never does. Only among the rows of one
raw write, when that write produces both a registry-read pointer and a row on a
registrar or wrapper resource, does replay keep the registry-read pointer
whichever row it restores first. So a wrapped `.eth` name registered again after
expiry and grace with a resolver selects that resolver rather than one set
through `NameWrapper.setResolver` during the earlier registration, or one its
still-recorded registry owner set through `ENSRegistry.setResolver` earlier in
the same block, since registry authorisation checks only the recorded owner.
Explicit clears keep their position too. A restored row without a full raw
position falls back to block time, where a registry-read pointer from the same
block keeps out rows on other resources.
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L666-L671 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L1009-L1019 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L17-L20 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L89-L95 @ ens_v1@91c966f)
Record
attribution remains node-keyed and provider-free. If a registrar registration
makes the registrar resource current before the retained registry-only
authority can be materialized, the same observation still marks that retained
authority's surface known. A later registrar release can therefore restore the
existing registry resource and its direct-registry owner instead of losing the
known name.
An old-registry resolver selection stops being eligible when either a
current-registry `NewOwner` or `Transfer` creates that node's current-registry
record. The ownership observation persists the
[registry fallback handoff](glossary.md#registry-fallback-handoff) across replay;
if the old pointer was already linked, later linked zero-resolver events
retract it from every registry, registrar, or wrapper resource to which it was
linked, including a resource from an authority epoch that ended before the
handoff. An old-registry `Transfer` cannot clear a resolver
selected from the current registry.
The root resolver is the frozen exception: current-registry ownership does not
retract its old-registry pointer or suppress later old-registry root updates.
(upstream: .refs/ens_subgraph/src/ensRegistry.ts:L243-L248 @ ens_subgraph@723f1b6a)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistryWithFallback.sol:L18-L24 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L60-L68 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L75-L82 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistryWithFallback.sol:L48-L54 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L150-L172 @ ens_v1@91c966f)
A resource-less record event cannot create a binding, and name and record reads
expose the inventory only when the name's current readable control resource or
`serving_resource_id` selects it. Resolver-local events are accepted only under the manifest and
current-resolver rules documented in
[`manifests.md`](manifests.md).

The resolver classification also carries effective manifest-declared
[`read_features`](manifests.md#required-fields). A supported inventory copies
`ensip19_default_address` into `provenance.read_rules` with source key
`addr:2147483648`. `selectors` and `entries` remain exact `RecordChanged`
observations: Project does not fabricate target coin types or rewrite the
default entry. ENSv1 `ContenthashChanged` normalized state uses
`contenthash_hex` with `value_retained=false`. ENSv1 and Basenames
`AddressChanged` normalized state uses decimal `coin_type`,
`address_bytes_hex`, and `value_retained=false`, except that coin type 60 with
an exactly 20-byte payload preserves the scalar `value` envelope used by the
legacy `AddrChanged` event.
(upstream: .refs/ens_v1/contracts/resolvers/profiles/AddrResolver.sol:L22-L24 @ ens_v1@91c966f) (upstream: .refs/ens_v1/contracts/resolvers/profiles/AddrResolver.sol:L47-L70 @ ens_v1@91c966f)
(upstream: .refs/basenames/src/L2/resolver/AddrResolver.sol:L43-L66 @ basenames@1809bbc) (upstream: .refs/basenames/src/L2/resolver/AddrResolver.sol:L76-L82 @ basenames@1809bbc) (upstream: .refs/basenames/src/L2/resolver/AddrResolver.sol:L108-L110 @ basenames@1809bbc)
(upstream: .refs/basenames/src/L2/resolver/AddrResolver.sol:L116-L121 @ basenames@1809bbc)
Project reconstructs a retained contenthash entry as
`value={"encoding":"hex","bytes":"0x..."}` and retains an address entry as
scalar `value="0x..."`. An empty `contenthash_hex` or `address_bytes_hex`
payload becomes an exact `not_found` entry with `value` omitted. The nested
`value.bytes` address compatibility shape receives the same empty-value
classification.

Project classifies an exact 20-byte-zero `addr:60` as `not_found`, with `value` omitted, behind an
ENSv1 registry, registrar, or wrapper resolver pointer, or a Basenames registry resolver pointer.
This covers current scalar and retained nested `value.bytes` envelopes; other origins, types,
nonempty lengths, and nonzero values remain stored successes. Project keeps the entry and selector, changes
no raw facts or normalized events, and records selected nonempty exact absences in
`provenance.exact_nonempty_not_found_record_keys`, a sorted, deduplicated array
omitted when empty. Only the scoped zero20 predicate adds `addr:60`.
Rust and SQL block default derivation only for a matching exact `addr:60`
`not_found` entry. Orphan markers are ignored and exact successes still win.
Empty or missing exact values retain permitted fallback. This private marker
adds no read rule or authority; non-authoritative coverage remains unsupported.
Marker-producing Project, both readers, and rebuilt rows must reach one
maintainer-selected publication boundary before affected reads become public.
(upstream: .refs/ens_v1/contracts/resolvers/profiles/AddrResolver.sol:L36-L40 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/resolvers/profiles/AddrResolver.sol:L81-L84 @ ens_v1@91c966f)
(upstream: .refs/basenames/src/L2/resolver/AddrResolver.sol:L93-L99 @ basenames@1809bbc)

Rows produced under an earlier [interpreter content
hash](glossary.md#interpreter-content-hash) may retain the nested `value` object
until the [re-derivation boundary](glossary.md#re-derivation-boundary) completes.
They are not serving-eligible with the matching API during that interval;
shared readers nevertheless normalize both the nested bytes object and scalar
address forms. This hash rotation requires a complete retained-range Interpret
re-walk and Project rebuild before publication, with no manifest change.

For coin type 60, the multicoin `AddressChanged` payload takes precedence over
its immediately adjacent compatibility `AddrChanged` sibling in the same
transaction, so an empty multicoin clear remains empty instead of becoming a
retained zero-address value. The paired logs share one effective ordering
position; any later independent write in that transaction still wins.
(upstream: .refs/ens_v1/contracts/resolvers/profiles/AddrResolver.sol:L47-L65 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/resolvers/profiles/AddrResolver.sol:L68-L85 @ ens_v1@91c966f)
Removing the feature, changing to an unflagged resolver, or
rotating a proxy to an unflagged implementation removes the rule on the same
scoped rebuild. Full and incremental rebuilds select the feature from the same
current resolver classification.

A pointer from `ens_v2_registry_l1`, `ens_v2_root_l1`, `ens_v1_registry_l1`,
`ens_v1_registrar_l1`, or `ens_v1_wrapper_l1` whose target is a
supported
[ENSv1 mirror resolver](glossary.md#ensv1-mirror-resolver-ensv1_mirror_resolver)
(`classification.role = ensv1_mirror_resolver`, declared under
[`manifests.md`](manifests.md#ensv1-mirror-resolver-declarations)) is not
attributed on the mirror's own address, because the mirror stores no records.
Project models the call the mirror makes instead. The mirror finds the resolver
with `RegistryUtils.findResolver` over the ENSv1 registry its declaration names:
the walk reads the DNS-encoded name toward the root and selects the nearest
node, the exact node first, whose registry resolver is nonzero; the root node is
never consulted. It then keeps that resolver only when it was found at the
queried node or supports `IExtendedResolver`, and otherwise answers with no
resolver. It does not continue the walk past a rejected ancestor to look for a
farther one. A kept resolver is called with the caller's calldata: an immediate
resolver at the queried node receives the queried node's getter call and
answers from its own storage for that node, while an `IExtendedResolver`
receives `resolve(name, data)` and answers by its own logic.
(upstream: .refs/ens_v2_sepolia_20260916/contracts/src/resolver/ENSV1Resolver.sol:L40-L43 @ ens_v2_sepolia_20260916@366de741)
(upstream: .refs/ens_v2_sepolia_20260916/contracts/src/universalResolver/libraries/LibResolution.sol:L39-L48 @ ens_v2_sepolia_20260916@366de741)
(upstream: .refs/ens_v1/contracts/universalResolver/RegistryUtils.sol:L25-L38 @ ens_v1@91c966f)
(upstream: .refs/ens_v2_sepolia_20260916/contracts/src/resolver/AbstractMirrorResolver.sol:L66-L74 @ ens_v2_sepolia_20260916@366de741)
(upstream: .refs/ens_v1/contracts/universalResolver/ResolverCaller.sol:L66-L70 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/universalResolver/ResolverCaller.sol:L88-L96 @ ens_v1@91c966f)
(upstream: .refs/ens_v1/contracts/universalResolver/ResolverCaller.sol:L108-L127 @ ens_v1@91c966f)
An ENSv1 name that points at the mirror is walked the same way. Its own
registry node names the mirror, so the mirror would call itself, and the walk
selects the mirror and serves `unsupported` below, never an empty record set.
(upstream: .refs/ens_v2_mainnet_20261002/contracts/src/resolver/AbstractMirrorResolver.sol:L67-L69 @ ens_v2_mainnet_20261002@b1f97b91)
(upstream: .refs/ens_v2_mainnet_20261002/contracts/src/resolver/ENSV1Resolver.sol:L40-L43 @ ens_v2_mainnet_20261002@b1f97b91)

The family inventory reader reproduces this from current pointer keys and
classification at the selected publication. The registry's
resolver per node is the latest canonical `ens_v1_registry_l1`,
`ens_v1_registrar_l1`, or `ens_v1_wrapper_l1` `ResolverChanged` that addresses
that namehash, clears included and whether or not the event is linked to a
logical name or resource (the registry sets resolvers for nodes nobody owns in
ENSv1, whose [pre-surface](glossary.md#pre-surface) pointer keeps both null).
The addressed name is read in the adapters' shared ENSv1 node order:
`after_state.child_node`, then `after_state.namehash`, then `after_state.node`.
A state-derived pointer for a newly linked child keeps the `NewOwner`
observation, whose `node` is the parent and whose `child_node` is the child, so
it is the child's pointer, not the parent's. Pointer reduction and the history reader use this same node identity. The consulted
nodes are the queried name's surface and each proper ancestor surface below the
root, matched by label suffix in the same namespace; the nearest consulted node
with a nonzero resolver is selected. The walk reads only canonical surfaces
anchored at or below the publication's block, as the name summary does. A
surface Interpret wrote ahead of Project is not consulted until Project
publishes its block. A suffix is matched on raw labels when the
queried surface and the candidate both store them, and on the label hashes of
the suffix when either stores none.
When the selected resolver is a supported, same-namespace `ens_v1_resolver_l1`
declaration that is not itself a mirror and the selection is the exact node,
the mirrored resource is re-pointed at that resolver for the queried node and
the ordinary node-keyed attribution above computes its `selectors`, `entries`,
`unsupported_families`, `last_change`, record version boundary,
`provenance.record_event_ids`, `provenance.attributed_event_ids` (when the
reader fills it), `provenance.read_rules`, and `exact_nonempty_not_found_record_keys` exactly as
for an ENSv1 name served by that resolver. An ancestor selection is never
derived through, so the queried name never serves the ancestor's records or the
ancestor resolver's storage for the queried node.
`provenance.resolver_address` and
`provenance.resolver_pointer_event_id` stay the name's own mirror pointer, and
`provenance.mirror = {resolver_address, mirrored_source_family:
"ens_v1_resolver_l1", mirrored_registry_source_family: "ens_v1_registry_l1",
mirrored_registry_address, queried_node, mirrored_node, mirrored_name,
ancestor_depth, forwarding, mirrored_resolver_address, mirrored_resource_id?,
mirrored_pointer_event_id, mirrored_pointer_source_family}` records the walk
(`mirrored_resource_id` only when the selected pointer event carries one):
`mirrored_node` and `mirrored_name` are the selected registry node and its raw
name (its [rendered name](glossary.md#rendered-name) when its surface stores
no raw label bytes), `ancestor_depth` is `0` for the exact node and otherwise the number of
leading labels the walk stripped, and `forwarding` is `direct_call` or
`extended_resolve` per the selected resolver's declared read features. That
mode is inferred from the declaration alone. It does not claim that a call
happened or that the selected resolver passed the mirror's check; an unsupported
row's `mirrored_unsupported_reason` records a rejection.

Otherwise the row is `unsupported` with `mirrored_resolver_not_projected`, no
selectors, no entries, no record, link or attributed event ids, and no read
rules. Either no consulted node has a nonzero resolver
(`provenance.mirror` then carries only the registry fields and `queried_node`),
or the selected resolver cannot be derived through:
`provenance.mirror.mirrored_unsupported_reason` is
`resolver_classification_missing` (unclassified, or declared in another
namespace), the resolver's own unsupported reason, `mirrored_resolver_is_mirror`,
`mirrored_resolver_not_ensv1`, `ensip10_extended_resolver` (an ancestor whose
answer for a descendant is resolver-defined), or `ancestor_resolver_not_extended`
(an ancestor the mirror rejects because it does not support
`IExtendedResolver`), alongside the selected node. The classification reasons
come first, so an ancestor reason only marks an ancestor that would otherwise be
eligible. The row keeps the name's own mirror pointer as its boundary and
`provenance.resolver_address`, and the selected ancestor's address and pointer
event stay in `provenance.mirror`. This marker is internal composed
provenance only: the API's `include=inventory` and name-record diagnostics do
not serialize it, `data.resolver` stays the mirror, and an explicit live
fallback follows the ordinary verified-execution contract. A
mirror whose own classification is unsupported or belongs to another namespace
keeps the ordinary resolver reason or `resolver_classification_missing`. The
composition reads consulted surfaces, registry-node pointers, classification
and node-record values from the same admitted family snapshot. Reading an
ancestor adds no authority or exact-name row for it. A changed pointer,
classification or record is visible on the next composition, without a
persistent subscriber rebuild or temporary-table dependency expansion.
Address-to-record reads consume the same supported mirrored inventory as
name-side reads.

For ENSv1, an admitted current resolver may contribute supported address, text,
and contenthash inventory. An unlisted or unsupported resolver family stays
explicitly unsupported. For ENSv2, current-emitter version evidence may define a
boundary while the unadmitted resolver profile still publishes no record
values. Basenames record facts remain gated by the admitted Base resolver
profile. Readers enforce this on the inventory row itself: the records route,
name detail, batch lookup, the
`resolves_to` reader, and the divergence-ledger comparison take
values only from a `supported` row. Entries retained on an `unsupported` row are
diagnostics for operators, never answers
([api-v1-routes.md](api-v1-routes.md#get-v1namesnamerecords)).

`GET /v1/names/{name}/records` reads this inventory for `indexed` behavior,
and for every source to derive its default key set and `include=inventory`
container. `verified` and `auto` may use fresh schema-v2 lookup as described in
[`execution.md`](execution.md); they never read a legacy execution cache.

## Primary names

The reverse families retain declared claim state plus internal rolling
reverse-name polling selection state. Supported claim statuses are `success`,
`not_found`, `unsupported`, and `invalid_name`. A successful row keeps the raw
claim and whether its bytes already equal the normalized claim. The internal
selection columns are not claim fields and readers never select them. Project
does not persist a verified-primary result or trace identity.

For a retained `ReverseClaimed` tuple, Project joins its `reverse_node` to
node-keyed `NameChanged` records on the current registry resolver. No forward
name surface or resource attribution is needed. Resolver records written before
the tuple or before a resolver pointer change remain eligible when that resolver
is current. Changing the reverse node's owner alone does not clear its stored
name (upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L170 @ ens_v1@91c966fe).
The reverse registrar emits the tuple before assigning the registry
resolver, then writes the name through that resolver
(upstream: .refs/ens_v1/contracts/reverseRegistrar/ReverseRegistrar.sol:L83 @ ens_v1@91c966fe)
(upstream: .refs/ens_v1/contracts/reverseRegistrar/ReverseRegistrar.sol:L129 @ ens_v1@91c966fe).

Project selects the last canonical name write or record-version reset for that
node and resolver at the projection head, ordered by block, transaction, log,
and emission ordinal. A version reset or blank name yields `not_found`;
Names retained only as bytes yield `unsupported`. Changing away from a resolver stops
using its name; changing back exposes that resolver's retained current-version
name. This follows the resolver's version-keyed storage and reset behavior
(upstream: .refs/ens_v1/contracts/resolvers/profiles/NameResolver.sol:L17 @ ens_v1@91c966fe)
(upstream: .refs/ens_v1/contracts/resolvers/profiles/NameResolver.sol:L28 @ ens_v1@91c966fe)
(upstream: .refs/ens_v1/contracts/resolvers/ResolverBase.sol:L21 @ ens_v1@91c966fe).
Name, version and resolver changes update their family keys; the claim reader
selects their current state. Explicit `NameForAddrChanged` tuple claims retain
their existing event path. These are declared claims; forward verification
remains request-scoped.

The ENSIP-19 `default.reverse` registrar's `NameForAddrChanged` keys its own
tuple at coin type `2147483648`, with `<address>.default.reverse` as its
reverse name; the tuple's claim is the latest such write. The reader applies
the ENSv2 Universal Resolver's reverse order to a coin type `60` read. When the
reverse node's current resolver is nonzero, the `addr.reverse` claim, after any
hydration overlay, is served with its own status, whatever name it holds: an
empty name, a cleared record version and a resolver with no projected name are
all `not_found`. The reader serves the same namespace's `default.reverse`
claim, under the requested coin type, only when the reverse node has no nonzero
resolver and that tuple exists. With no `addr.reverse` tuple, the reader checks
the registry projection for the node's resolver first, so a node claimed
through a reverse registrar no manifest admits also stops the default. A served
`default.reverse` claim keeps its own status, so an empty default name is
`not_found`
(upstream: .refs/ens_v1/contracts/universalResolver/RegistryUtils.sol:L33-L37 @ ens_v1@91c966f)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/universalResolver/AbstractNormalizedUniversalResolver.sol:L247-L249 @ ens_v2_sepolia_20261001@07e55a05).
The projection knows a resolver's name only from that resolver's admitted
events or hydration, so a reverse node pointing at an unadmitted resolver
answers `not_found` here while the chain would return that resolver's name. See
[upstream divergences](upstream.md#known-divergences).

A configured mainnet head block prepares reverse hydration
before opening the publication transaction. A short preparation transaction uses
the normal pointer and reverse reducers to include the new block's candidates,
then closes before the hash-pinned RPC calls. The publication transaction checks
the predecessor, input revision and block hash again, reduces the events, and
accepts an answer only for the same selected reverse node and resolver. The
result and its baseline enter F12's owned row set and are journalled with the
family marker, including refresh work on empty blocks. Only the head block
hydrates, and a read ends in one of the four outcomes of
[follow-only hydration](#follow-only-hydration). A call that fails inside an
answered aggregate retracts the overlay (fail closed) and the block publishes;
a head block at least 7,200 blocks later may retry through the bounded rolling
selection, unless fresh selector evidence first clears the delay. A batch that
fails as a whole retracts nothing. Successful not-found is distinct from both.
Attempt cohorts use the monotonically increasing publication generation. The reader also binds
the overlay to its selected node/resolver and readable block hash.

Replay, rebuild and catch-up blocks perform no hydration RPC. Undo restores the previous overlay
with its row, and new or changed selectors use event-derived claims until a later
head block refreshes them. Rebuild ranges retain their existing behavior.

Each hydrating block selects every eligible tuple the block changed and at
most 250 additional eligible tuples. The rolling tuples receive the reserved
quarter of calls before changed work, ordered by their attempt cohort and
address. Each class is grouped separately: tuples without a size limit fill
aggregates in request order, limited ones are packed by limit, and aggregates
are ordered by their earliest member. After the reservation, changed work
gets the remaining calls before unfinished rolling work. The call and time
limits of [follow-only hydration](#follow-only-hydration) decide how many of
them the block reads. Failed children still cooling are skipped before the
rolling selection, so they cannot hold the oldest cohort in place.
Rolling selection orders never-attempted tuples
first, then the least recently attempted group; within a group it uses the
oldest successful hydration height and stable tuple identity. Attempts use the
publication generation as a durable ordering value, `attempt_ordinal`. It only
orders the rotation. `attempt_limit` is the largest aggregate the tuple may
next be sent in after its aggregate failed, and `attempt_failures` counts the
reads in a row that observed no name; both are scheduling state, journalled
and undone with the row. `hydrated_name`, `attempt_block`, `attempt_hash` and
`baseline` are the observation: the name, the block it was observed at and the
selector it was observed for, always written together.

A tuple whose own call failed inside an answered aggregate advances in the
rotation with a cleared name and a 7,200-block retry delay, so the reader
serves the event-derived baseline.
A deferred tuple advances in the rotation too, but keeps its observation: only
the scheduling columns change, so a tuple that cannot be read does not hold the
oldest group's place and block the groups behind it, and its name is never
shown as observed at a block where it was not. A tuple that was not observed
is not written and keeps its place. These counters never make a failed result
readable. A completed same-head run performs no extra hydration tick.
Subsequent head blocks refresh eligible tuples; replay remains provider-free.

A hydrated reverse name is therefore the last name successfully observed for
the tuple's current reverse node and resolver, served with the block and hash
it was observed at. It is not a confirmation of the name at the served block:
an event-silent change made after that block appears only once a later head
block reads it, and a failed refresh in between keeps the earlier name.

The reader accepts an overlay only while its baseline reverse node and resolver
still match the current claim and its hydration block remains readable. A
selector change after replay immediately exposes the current event-derived
claim, even if undo restored an older overlay. Successful empty responses mean
`not_found`; an invalid name remains `invalid_name`; failed calls add no claim.

Verified ENS/60 primary-name status is computed per request by schema-v2 lookup.
It does not require a projected declared claim: the route performs a fresh
reverse lookup, requires that live claim to be byte-normalized, and accepts it
only when the forward address matches. A projected claim, when present, remains
an indexed candidate and an input to the pre-forward authority gate; tuple
presence alone does not prove primary status.

## Reorg and redo

Canonicality change, manifest change or interpreted-content replacement stamps
the affected Project range. Project undoes family publications to a trusted
base and replays activated canonical input. The family journal includes child
history, current keys, derived indexes and hydration overlays. The durable
repair record tracks the attempt and its `undoing`, `replaying`, `rebuilding`
or `complete` state. The old pre-delete resolver, expiry-root and child-history
handoffs are removed: replay starts from the restored per-key state, rather
than trying to rediscover affected names from deleted aggregate serving rows.

A reset rebuild clears chain-local family state and derives it again from
retained interpreted input. Readers refuse the rebuilding marker. A malformed
undo journal is a data-integrity failure, not permission to silently discard
it; an operator can choose a rebuild after investigating. The family marker
and repair record are the restart boundary, independent of a process's last
in-memory batch. There is no reusable execution cache or invalidation worker.

`phase-runner rewind` selects an exact stored readable ancestor, marks the
displaced suffix orphaned through normal head publication, and stamps downstream
redo. Before changing heads or lineage, it refuses to orphan the end of an
unfinished Ingest or Interpret redo that
[Live cannot bring back](chain-intake.md#redo-and-rewind). Complete the reported
redo with configured sources before retrying. It also refuses while Project has
not completed and would keep Live from starting.
Historical API reads serve only when eligible projection materialization
exists for the selected positions; they never overwrite newer current rows or
fall forward to current state.

An interpreter content-hash rotation requires a full-history Interpret and
Project walk. Phase state and API admission refuse to mix output from different
compiled hashes.

A change of the chain's ENSv2 root registry admission (the
[Universal Resolver cutover](glossary.md#universal-resolver-cutover)) has no
block of its own. Manifest sync writes it with none, so the new manifest set
applies at every block. The first family publication that composes with another
admission than the marker before it composes every name again, inside its own
transaction: every name with a surface at or below its block, and every name
with a stored summary or lookup row. Above 50,000 such names a followed
publication is refused before it composes any, on every attempt. The error
names the full Project redo, which composes them in ranges. The supervised
runner halts on it once, without retrying, even when family failures are
retried, and so does a one-shot `phase-runner redo`. A rebuild's first
publication is not capped, and neither is a rebuild range before its
[composition pass](glossary.md#composition-pass): such a range composes nothing,
so it sweeps nothing, and the pass composes every name once, in chunks.
An undo restores the earlier admission
with the marker, and the replayed block composes every name again. A followed
publication therefore leaves the rows a rebuild under the same manifest set
leaves at the same block. Manifest sync still moves the phase hashes, so an
attested Interpret and Project redo adopts every manifest change. It starts at
the change's first effect, except that a change to the ENSv2 root or registry
family keeps the full range, and so does a migration manifest change other than
an address added or moved
([manifest-authority marker](deployment.md#manifest-authority-marker)).

## Owned key families

Project keeps per-key current state for the facts readers compose, grouped by
owned family: name identity and binding candidates,
registration and lease state, wrapper state, registry ownership, resolver
classification, the registry-node and resource resolver pointers, node and
record-id records with resolver links, grants and account approvals,
ENSv2 registry entries, child edges, reverse tuples and claims, the address associations, and
the child listing with its counts. Each row
belongs to one key and holds what the latest events of that key left, clears
included: a zero pointer, record id `0` or a revoked grant
stays a row. A row goes only when nothing remains for its key. Each grant also
carries `registration_position`, the the position of the resource's latest `RegistrationGranted` or
`RegistrationReserved` before the grant, earlier events of the grant's own block
included, so the publishing steps can tell which registration of the resource a
grant was written under. Permission composition uses that position with the current resource lifecycle
when deciding whether the grant remains effective.

The Universal Resolver proxy family (`project_universal_resolver_proxy`) keeps,
per declared `ens_execution` proxy, the implementation its latest `Upgraded`
installed and how Interpret classified it against the manifest. The phase
runner's monitoring reads these rows. No name read does. The composed name
reader decides the
[Universal Resolver cutover](glossary.md#universal-resolver-cutover) from the
admitted ENSv2 root registry, once per batch. The cutover moves the served
expiry of reserved `.eth` names and withholds resolution from `.eth` names
ENSv1 decides without a live ENSv2 entry (`docs/api-v1.md` § Expiry and
grace). Schema-migration `20260929200000_project_universal_resolver_proxy.sql`
adds the table. An upgrade of a declared proxy writes its row and no other
family row.

Because the cutover can replace the served expiry, the composed registration
also keeps `registration.ens_v1_expiry`: the expiry of the latest admitted
BaseRegistrar event the expiry read selects for the name, before that choice,
and `null` when the selected event is not the BaseRegistrar's (a subname, an
ENSv2 registration). The API serves it as `ens_v1.expires_at`
(`docs/api-v1.md` § Naming dictionary). It is composed at read like the rest of
the registration block, so no stored family changes, but the code that composes
it is interpretation input and rotates the interpreter content hash
([deployment](deployment.md#ensv1-lease-date-on-name-rows)).

F5 keeps two independently owned pointer keys. `project_resource_pointer` keeps
one resource's latest pointer, including unnamed changes, for root and
wildcard composition. `project_named_resource_pointer` keeps the latest named
`ResolverChanged` per `(chain_id, resource_id, logical_name_id)`, clears included.
Only events carrying both keys write it; unnamed changes and changes naming
another name leave it alone. A release does not delete a pointer fact: the
composed reader still applies its binding and reachability rules. Both reducers
use the same canonical event order and before-image journal as every family.

The composed name reader fetches named pointers by exact resource/name pairs.
The bound-name list reads no pointer key at request time. The family step stores
each name's served resolver and order name on its name summary, and a block that
writes a named pointer composes the name it names again. The summary writer counts a
surface's raw bytes and shadow state only from the block of its preimage witness. A page reads one range
of one of the summary's two order indexes, the one the resolver's binding support picks,
from its cursor and stops one name past its last
([storage](storage.md#table-ownership)).
Project's raw-name sweep reads the surfaces without raw bytes through
`name_surfaces_project_suffix_hash_idx`, on `(namespace, hash_array_extended(raw_labels, 0))`.
That index has no chain column, so the sweep's chain condition filters inside each
namespace's range, which holds those surfaces of every chain.

Schema-migration `20260929140000_named_resource_pointer.sql` adds the named key
table to an existing phase schema and atomically clears all family rows, the
marker, journal and repair record when the table was absent, including
`project_name_summary` when it exists.
The next family
run rebuilds from canonical interpreted input; fenced reads remain stale until
the new publication is live. Reapplying the migration preserves an existing
publication. Fresh initialization installs the same table from the baseline.
The reducer source participates in the shared content fingerprint, so an older
family build cannot be served under the new binary's hash.

Registration and lease state also keeps every registration, renewal, release,
reservation, expiry change and token transfer of a lease or ENSv2 triple as a
row of its own, never pruned. Each row keeps the name the adapter emitted,
which nothing rewrites, beside the name the ENSv1 registrar and wrapper linking
gives it. The address-to-name and address-to-record index rows are not kept
state: after every block and every undo they are derived again for the keys the
block touched. A block that changes an ENSv1 registry node's owner row or one
of its child edges touches the node's `<namespace>:<node>` name id, with or
without a surface, so the index rows of a registry child follow its registry
owner; a registrar transfer of the node's lease touches the same id. Resolver classification classifies a resolver at the block that
changed its candidates, the pointers that name it, its proxy upgrades, a
discovery edge, address or declaration of it, or the [active manifest
set](glossary.md#active-manifest-set-family-block), with the
manifests active at that block.

Lifecycle discovery eligibility is separate from authority coverage. A selected canonical
allocation sets internal evidence during the shared fold. Only that evidence plus the exact
`current_authority_not_projected` reason admits an otherwise unsupported row to search and
finite expiry/grace discovery. The composed list transport preserves the original coverage
and carries a separate eligibility bit. No binding, relation, permission or resolver access
is created, and other unsupported reasons remain excluded.

One family is not event-keyed: the [name summary](glossary.md#name-summary)
(`project_name_summary`) holds, per name, the fields the child and label lists
filter, sort and count by inside one statement: the selected authority arm,
whether the name has a serving resource, the registration status, the expiry
and registration times, and whether the latest registry Transfer attributed to
the name names the zero owner, attributed by the child-read contract (by the name the Transfer carries, else the latest named registry event of
any kind of its resource and family, read from the readable interpreted events,
else an active surface at its node), and the owner the name row serves
(`control.owner`, the token holder, else the registry owner, and none on a
released name; lower-cased), which the
registry labels' `owner` and `exclude_owner` filters read. It also holds the
expiry selector of the names-by-expiry listing: `expiry_listable`, whether the
name composes a lifecycle-eligible row whose registration carries a finite expiry, and
`public_authority`, the public `authority` that row serves; for a listable name
the stored expiry is the expiry the listing serves, and the listing selects its
page's names by these fields before it composes any. It also holds the
bound-name selector of the resolver overview's `bound_names`: the resolver the
name row serves (`resolver_chain_id`, `resolver_address`), whether the row passes
every bound-name rule except the resolver match and the binding-enumeration
capability gate (`resolver_listing_eligible`), whether the row is exempt from
that gate (`resolver_support_exempt`), the surface's raw name (`raw_name`,
null when the surface stores no raw bytes), and the page order key: the name
rendered from chain data alone (`order_name`: the raw name, else each label as
`[<labelhash>]` cut to its first 2000 bytes), namespace and namehash. The listing selects its page's names
by these fields and reads the capability from the resolver's classification at
request time. Every name with a
surface has a row, including one whose surface stores no raw label bytes. The
summary holds no name text built from label preimages, only the raw name its
surface stores, and its composition reads no label preimage, so an imported
preimage never changes a stored summary. The selected arm remains available when an unreadable token
lineage withholds the composed name row: child relations still use that selection,
while optional name fields remain absent. A list cannot compose those at read for every child of a parent, so
the name row is composed at read except for this summary, which is
stored. After a block writes its other family rows, and on a block that writes
none, the family step composes the summary again, with the composed name
reader's own selection, for every name the block touched: the names, nodes and
resources of every row its journal names, each resource widened to the names
whose candidates, key states, association targets, lifecycle events, wrapper
row, owner events or pointer read it, every name a registry event carries on a
resource that a registry event of a block since the family marker's carries
(such an event can move the resource's unnamed Transfers to another name, and a
rebuild range composes once for all its blocks), every name whose surface
appeared since the family marker's block, every name whose own retained resolver
pointer (`project_named_resource_pointer`) the block changed, every name a
`PreimageObserved` event since the family marker's block names (an observed
preimage gives an earlier surface its raw bytes in place), and every name whose
stored `recompose_at` the block's time has reached. On its first block after a
change of its input revision (a completed Interpret redo attempt or a new
interpreter hash), the family step also composes again every name whose summary
stores a raw name its surface no longer stores: a redo that releases a
surface's preimage witness clears the surface's raw bytes in place, at a block
the family step may not replay. Finite lifecycle expiry and
the summary expiry used for ordering are exact numeric Unix seconds, including
the full finite ENSv2 `uint64` range. Family readers, expiry indexes, retained
keys and undo journals preserve the integer without calendar conversion or
floating-point rounding. Contract-specific absent-expiry classification occurs
with the selected registration context; a large finite value stays finite. The
API renders the integer as a decimal string (see
[the timestamp contract](api-v1.md#timestamp-format-and-absent-expiry)).
`recompose_at` is the first second
at which the name's composition can change with no fact changing: a binding
interval opening or closing, a NameWrapper expiry or grace boundary, or a current
ENSv2 resolution-path entry/fallback expiry. It is
stored in Unix seconds, since a NameWrapper expiry can lie past the last
instant a timestamp holds, and kept for a name that composes no row. A summary that
changed is journalled and written like any other family row, so an undo
restores it from the journal and composes nothing; a rebuild composes every
surfaced name.

Before consuming due summary clocks, the publication captures affected resolution
names in a transaction-local SQL work table. The set includes full label-hash
suffix descendants at arbitrary supported depth, hash-only names and names that
have never served a resolver. Changed physical registries expand their current
and just-replaced mounts. Original wrapper eligibility changes also expand the
registry's current mounts. Cutover changes and due clocks are dependencies.
Ordinary record values, record links and version-only pointer updates do not
expand descendants. The writer composes at most 1,000 affected names at a time,
journals the first summary before-image and retires active direct-divergence
evidence for withheld resolvers. A rebuild in ranges retires that evidence from
its [composition pass](glossary.md#composition-pass) and from every block it
composes after the pass, not from the ranges before the pass, which compose
nothing. It creates no persistent path cache or new
schema family. Normal publication and rebuild use the same decision. Undo
restores the journalled summary rows.

A touched name always recomposes itself. The `.eth` names under a name also
recompose when one of these changes can move their resolution paths. Each item
says which names it expands.

- An ENSv2 entry row is new or deleted, or its expiry, status, registry,
  resource or token changes. The registry is the one that emitted the entry
  (`registry_contract_instance_id`). This expands the name at that entry and the
  names mounted below it. A registry returns no subregistry and no resolver for
  an expired entry
  (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L280-L289 @ ens_v2_sepolia_20261001@07e55a05)
  (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L671-L673 @ ens_v2_sepolia_20261001@07e55a05).
- An ENSv2 `ResolverChanged` or `SubregistryChanged` event for an entry falls
  after the family marker's block, up to the publication's block. This expands
  the name at that entry and the names mounted below it, whatever the event
  changed. These are the normalized `ResolverUpdated` and `SubregistryUpdated`
  logs a registry emits when it sets an entry's resolver or subregistry
  (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/interfaces/IRegistryEvents.sol:L56-L70 @ ens_v2_sepolia_20261001@07e55a05)
  (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L148-L161 @ ens_v2_sepolia_20261001@07e55a05).
- A resource pointer row is new, or its resolver address changes. A change of
  its last nonzero resolver address counts too. This expands the name the
  pointer names and the names under it. An ENSv1 resource pointer that was an
  ENSv1 pointer before the change, or no pointer, and names the same name
  expands as an ENSv1 registry pointer change does, below. One ENSv1
  `ResolverChanged` of a name with a resource writes both rows, and no name
  reads an ENSv1 resource pointer of its ancestor: the ENSv1 mirror walk reads
  the registry pointer, and the ENSv2 path walk reads only ENSv2 pointer events.
- An ENSv1 registry pointer row is new, or its resolver address changes. This
  expands the name the pointer names and the names under it that read the
  pointer: names of three or more labels with no resolver of their own. ENSv1
  resolution uses the nearest node that has a resolver
  (upstream: .refs/ens_v1/contracts/universalResolver/RegistryUtils.sol:L25-L38 @ ens_v1@91c966f),
  and the name summary and lookup name composition read an ancestor's registry
  pointer only for a name below a `.eth` second-level name. The record
  inventory reads ancestors' pointers at any depth, and it recomposes a
  resource through its own dependency on each node it read, not through this
  list. A pointer with no resolver, an empty one or the zero
  address counts as no resolver. When the same name also expands for any other
  reason in the publication, every name under it expands.
- A resource pointer is deleted or moves to another name. This expands the name
  it named before and the names under it. After a move it also expands the name
  it names now and the names under that.
- A resolver's classification changes while it is supported before or after the
  change, a deleted supported row included. A walk reads a classification only
  while it is supported, so a change between two unsupported or missing rows
  expands nothing. A name whose registry pointer, or ENSv1 resource pointer,
  names that resolver reads it as its own pointer, so it expands as an ENSv1
  registry pointer change does, above: the name, and the names under it of three
  or more labels with no resolver of their own. A name whose resource pointer
  of another family, or of none, names it expands with every name under it, and
  so does a name that also expands for another reason in the publication. When
  an ENSv2 event set a resource pointer that names the resolver, the name at
  that event's entry and the names mounted below it expand too. An ENSv2
  resource pointer cleared when its
  canonical name was retired can still have that resolver as its last nonzero
  resolver. It expands the name at the entry of its resource's latest physical
  pointer event, and the names mounted below it, when that event still sets the
  resolver ([published lookup state](#published-lookup-state)). A
  classification change of the
  [v1 fallback resolver](glossary.md#v1-fallback-resolver-ensv1resolver-exposed-as-v1_resolver)
  expands every `.eth` name.
- An input of wrapper eligibility changes. A name mounted in a [migration
  registry](glossary.md#migration-registry-wrapperregistry) reads it from its
  original child, the ENSv1 node with the same label under the wrapped name the
  registry was created for. The inputs are the class of that node's
  [getter-visible owner](glossary.md#getter-visible-owner) (unknown, zero or
  nonzero) and the node's NameWrapper row. For the row, they are the row
  appearing or going, the name it names, whether it has a modifier (a recorded
  NameWrapper event that last set its state), its `PARENT_CANNOT_CONTROL` fuse
  (fuses & 65536) and its stored expiry. They count for every ENSv1 node, since
  any node can be an original child. This expands the node's name and the names
  under it. A wrapper row that moves to another name expands both names.

These inputs follow the migration registry's own test. The registry returns the
v1 fallback resolver for a label whose original child is still migratable
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/WrapperRegistry.sol:L189-L197 @ ens_v2_sepolia_20261001@07e55a05).
The original child is the node with that label under the node the registry was
created for
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/WrapperRegistry.sol:L125-L134 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/WrapperRegistry.sol:L312-L327 @ ens_v2_sepolia_20261001@07e55a05).

- The test requires a nonzero ENSv1 registry owner of that node. The ENSv1
  registry reports zero for a node it owns itself
  (upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L123-L131 @ ens_v1@91c966f).
- It requires the node's `PARENT_CANNOT_CONTROL` fuse burned and its
  `IS_DOT_ETH` fuse clear
  (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/migration/libraries/LibMigration.sol:L85-L89 @ ens_v2_sepolia_20261001@07e55a05)
  (upstream: .refs/ens_v1/contracts/wrapper/INameWrapper.sol:L18-L19 @ ens_v1@91c966f).
- It reads the fuses through NameWrapper's `getData`, which clears them once the
  node's expiry passes
  (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L143-L154 @ ens_v1@91c966f)
  (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L843-L856 @ ens_v1@91c966f).
  NameWrapper reports the fuses and expiry it sets in its `NameWrapped`,
  `FusesSet` and `ExpiryExtended` events
  (upstream: .refs/ens_v1/contracts/wrapper/INameWrapper.sol:L27-L38 @ ens_v1@91c966f).
- A positive ENSv2 entry expiry for the label ends the fallback, which the ENSv2
  entry item covers
  (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/WrapperRegistry.sol:L316-L318 @ ens_v2_sepolia_20261001@07e55a05).
- `IS_DOT_ETH` is not an input, because it never changes on an original child.
  NameWrapper burns it only when it wraps a direct child of `eth`, and no other
  call can set it
  (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L996-L1015 @ ens_v1@91c966f)
  (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L358-L360 @ ens_v1@91c966f)
  (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L421-L436 @ ens_v1@91c966f)
  (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L524 @ ens_v1@91c966f)
  (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L575 @ ens_v1@91c966f)
  (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L608 @ ens_v1@91c966f)
  (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L1069-L1074 @ ens_v1@91c966f)
  (upstream: .refs/ens_v1/contracts/wrapper/INameWrapper.sol:L23-L24 @ ens_v1@91c966f).
  A migration registry is created for a name migrated under `eth` or under
  another migration registry, so its children sit at least two labels below
  `eth`
  (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/migration/LockedMigrationController.sol:L81-L83 @ ens_v2_sepolia_20261001@07e55a05)
  (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/WrapperRegistry.sol:L210-L217 @ ens_v2_sepolia_20261001@07e55a05)
  (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/migration/LockedWrapperReceiver.sol:L111-L121 @ ens_v2_sepolia_20261001@07e55a05)
  (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/migration/LockedWrapperReceiver.sol:L148-L164 @ ens_v2_sepolia_20261001@07e55a05).

The pointer, classification and wrapper eligibility items expand names by name.
Each such name also reads the retained ENSv1→ENSv2 migration evidence of itself
and of its ancestors. When that evidence holds a created registry, the names
mounted in that registry expand too. This is how a rebound name follows a change
of its original child.

A getter-visible owner that changes from one nonzero address to another does not
expand, and neither does a change of an ENSv2 entry's owner alone. A change to
any other field of a pointer row alone does not expand either. For a resource
pointer, those fields include its position and its boundary kind, the kind of
the latest `ResolverChanged` or `RecordVersionChanged` on its resource. A fuse
other than `PARENT_CANNOT_CONTROL` does not expand. An ENSv2 `ResolverChanged`
or `SubregistryChanged` event for an entry still expands through the ENSv2 event
item above.

A name whose [name surface](glossary.md#surface-name-surface) appeared since
the [family marker](glossary.md#family-marker)'s block, up to the publication's
block, always expands. Interpret can write a surface before Project publishes
its block, but no composition result depends on a surface anchored above the
publication's block. The mirror walk
([records shared through resolver links](#records-shared-through-resolver-links))
reads only surfaces at or below that block. So no name under the new surface read
it as an ancestor before its block, and from its block the names under it are
recomposed.

The capture is one statement, `project:families.resolution_paths.prepare`. It
looks names up in `name_surfaces` through two indexes Project owns there, and
entries that point at a changed registry through indexes that already exist
([storage](storage.md#table-ownership)).

- It finds the ancestors of each name an item expands by name, by the hash of
  each suffix of that name's label hash path.
- It finds the names under a changed path by the hash of its first label's
  entry key. The entry key is the label hash with its low 32 bits cleared, as
  [ENSv2 registry entries](#ensv2-registry-entries) defines it.
- The walk from the root registry reaches any other registry only through an
  entry whose `SubregistryChanged` event names it, an entry that points at it.
  For each registry that changed or holds a changed entry, the statement finds
  the entries with such an event. That set holds every entry that points at
  the registry at the publication. It can also hold an entry that pointed at it
  earlier. The walk reads each entry's latest pointer and decides, as it did
  before. An entry row that holds no resource is tied to its pointer by the
  event that last wrote the row, and the lookup reads only canonical events.
  That loses no entry: entry rows are undone with the journal before a replay,
  so at a publication no entry row cites an orphaned event.
- A registry is changed in a publication when an event of its blocks creates,
  upgrades or announces it, or when a name an item expands by name is, or sits
  under, a name whose retained ENSv1→ENSv2 migration evidence holds the
  registry's creation. The keys of the entries that point at it count as
  changed entry keys, and the statement finds the names that hold one, by the
  hash of the key.
- A changed entry of the root registry moves names whose last label has its
  key, and, where an entry points at the root, names that hold its label
  directly above that entry's label. The statement finds the first by that
  key's hash alone. A changed entry of any other registry moves only names that
  hold its label directly above the label of an entry that points at the
  registry. The statement finds those names, and the second kind under the
  root, by the hashes of both keys, so the index returns only the names that
  hold both. When the two keys are the same, it also looks up the entries that
  point at the registry holding that entry, and so on up, and adds the first
  key that differs, when there is one. A registry that no entry points at is
  never reached by the walk, so its entries read no name and select none.
- A change of the root registry itself has no entry to look up. The walk's
  first row carries it.
- It reads the ENSv1→ENSv2 migration evidence of each ancestor by name, one
  lookup for each ancestor.
- It reads the surfaces of the affected names last, and counts the names
  first. Up to 5% of the rows of `name_surfaces` it reads each surface by its
  primary or unique key, in a lookup that holds only the key. Beyond that it
  full-joins the names to the readable surfaces, which the planner can only
  hash or merge. It then reads `affected` once and every row of
  `name_surfaces` once. Either way it looks up each surface's block in
  `chain_lineage` by the block's key, in a lateral lookup that holds only that
  key and keeps the surface outside. These access paths hold on tables with no
  statistics too.
- The bound is 5% of the planner's row count of `name_surfaces`, across every
  chain the database holds. The full join reads that whole table, so its cost
  follows that count. A table never analyzed has no row count, and then the
  statement counts its rows, a million at most. 5% is the conservative end of
  the crossover measured between the two shapes.

The surfaces it reads then follow the names the publication touches and the
names under the entries that point at a changed registry, not the number of
names on the chain. Past 5% of the rows of `name_surfaces` the last step reads
every surface once instead of probing each name. A changed registry that no
entry points at reads no surface. The indexes change how the statement finds
its rows and not which names it selects.

Two cases still read every observed ENS surface:

- The classification of the
  [v1 fallback resolver](glossary.md#v1-fallback-resolver-ensv1resolver-exposed-as-v1_resolver)
  changes.
- A changed path has no labels, which is the root registry itself.

One more reads every surface that holds a label: a change of an entry whose
key equals the key of every entry above it on a route up to the root, such as
the `eth` entry of the registry the root's `eth` entry points at (`eth.eth`).
The lookup then holds that key alone.

A path whose first label hash is null also reads them all.

A manifest sync has no block position: its existing phase-hash
invalidation requires the normal full Interpret/Project redo.

The summary also stores the supported search row's public registration fields,
shaped by the same pure functions as the API. The publication transaction attaches
the stored wrapper expiry with the existing batched reader before serializing;
no deferred marker can be persisted. Exact seconds, omitted expiry, explicit null
and the reason for null survive a JSONB round trip. Search reads existing owner
and public authority columns. Creation stores only declared evidence and an
optional Basenames resource recipe; its publication-clock fallback remains live.

A Universal Resolver proxy upgrade refreshes no summary. The
[Universal Resolver cutover](glossary.md#universal-resolver-cutover) changes
only with the manifest set, and the full redo that adopts a manifest change
composes every summary again. When the resolution-path refresh writes a
summary the ordinary refresh already wrote in the same block, the first
before-image is kept, so undo restores the state before publication.

A stored summary is therefore refreshed when a block touches the name or its
scheduled boundary passes.
Inputs that change in place without either, such as a normalizer recompute of
a surface's visibility or a lineage readability flip, are covered because a
recompute only happens with a code change that rotates the interpreter
fingerprint, which rebuilds the families. A reorg goes through undo, which
restores the summaries from the journal.

### Child listing

F17 stores each parent's listed children, one row per child in `project_child_listing`, so the
subnames page, the registry labels page and the child counts read rows through indexes and
compose no child at read. A row holds the child's served fields, its stored name, the sort keys
and the label registry, and is composed by the children relation
(`crates/storage/src/families/topology/listing.rs`) at the block Project publishes. The stored
name spells a label from chain-observed preimages only. The stored relation and the stored
parent spelling both skip `label_preimages` rows whose `source_kind` is `ens_rainbow_import`
(`crates/storage/src/families/topology/children.rs:87`,
`crates/storage/src/families/topology/children/spelling.rs:64`). The rainbow-table import has no
block, so a row that read it would differ between a block-by-block run and a rebuild. A label
only the import spells therefore keeps its placeholder in the stored name, in `display_key` and
in `q` matching, however often its row is derived again, until a chain observes its preimage.
The reader spells it at read (`crates/storage/src/families/topology/listing_page.rs`), so
served names heal. TYR-339 moves stored names and sort keys to the imported form.

A label observed on this chain derives again, at that block, the rows that hold it. The family
step reads each other chain's new observations past a journalled watermark
(`project_child_preimage_watermark`) and derives again the rows that hold one of their labels.
Once the watermark has reached the other chain's finalized block (its safe block when finalized
is unset), a step reads every newer observation, so a label first observed there reaches the
stored name at this chain's next block. Until then a step reads about 1,000 observations,
rounded up to whole blocks of the other chain (`SOURCE_EVENTS` and `CUTOFF`,
`crates/project/src/families/derived/children/sources.rs:52` and `:75`). When that chain's
finalized block moves past more observations above the watermark than one step reads, in
ordinary catch-up or after an Interpret redo of that chain alone, a label waits about (the
observations above the watermark / 1,000) blocks of this chain.

`display_key` is the stored name in C collation, or its first 500 characters when it is longer
than 2,000 bytes. `expires_key` and `registered_key` are the child's name summary timestamps in
Unix seconds, -1 when it has none. `registry_address` is the ENSv2 registry whose labels the
child is one of, and `summary_owner` is the owner its name summary serves.

`project_child_listing_count` holds, per parent, the number of its rows under the empty
registry address, and per parent and label registry the number of that registry's labels. A
count of zero has no row.

After a block's name summaries, the family step reads a work list. A child is derived again,
under every parent that can list it, when the block touched its summary, an edge naming it,
its ENSv2 registration, its registry node, its NameWrapper row, a registrar lease of its node or
a preimage of its name or labels. It is also derived again at `recompose_at`, the second after
its NameWrapper expiry, when the ENSv1→ENSv2 migration gate keeps it only until then. A parent
is derived whole, in one statement, when the block moved its migration state, its ENSv2
subregistry pointer, its surface, its spelling or an address window of its subregistry. The
step compares the fresh rows with the stored ones, journals every changed row and count with
its before-image, and moves each count by the same diff. A parent derived whole is set to the
size of its fresh rows. Above 100,000 rows in one parent the runner logs a `WARN`. Undo restores
the listing, its counts and the watermarks from the journal.

The composition pass derives every parent whole in a children stream after the names stream.
Inputs that change in place with no block, such as a lineage readability flip, are covered by
the rebuild a hash rotation forces, as for the name summaries.

### ENSv2 registry entries

F16 keeps what an ENSv2 registry's own logs last said about each of its
entries, so a later reader can turn an operator approval into the tokens it
covers. An approved operator gets the roles the current token owner holds on a
token's own resource, and the registry keeps the owner per entry, not per name.
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L622-L636 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L638-L640 @ ens_v2_sepolia_20261001@07e55a05)
The permission reader joins approvals to `project_ens_v2_entry_owner`
([Permissions](#permissions)); no reader uses
`project_ens_v2_registry_parent` yet.

`project_ens_v2_entry_owner` has one row per `(chain_id, registry,
entry_key)`. The entry key is the registry's storage slot for a label: the
token id, resource or labelhash with its low 32 bits, the version, cleared.
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/utils/LibLabel.sol:L7-L16 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L677-L693 @ ens_v2_sepolia_20261001@07e55a05)
The row carries the current `token_id`, the current `upstream_resource` and
its `resource_id`, the entry's own `expiry`, a `status` and the `owner`, with
`owner_position` and `resource_position` naming the logs that last set them.
The reducer reads only the events a registry log produced itself:

| Registry log | Effect on the row |
| --- | --- |
| `LabelRegistered` | `status=registered`, `owner` the registrant, `expiry` set, resource cleared until `TokenResource` |
| `LabelReserved` | `status=reserved`, no owner, `expiry` set, resource cleared |
| `TokenResource` | `upstream_resource`, `resource_id` and `resource_position` set |
| `TransferSingle`, `TransferBatch` between two accounts | `status=registered`, `owner` the recipient |
| `TokenRegenerated` | `token_id` the new id; owner and resource kept |
| `ExpiryUpdated` | `expiry` set; an `unregistered` entry becomes `reserved` under the log's token id, with the resource cleared |
| `LabelUnregistered` | `status=unregistered`, no owner, `expiry` the block time |

A mint or burn is not a transfer: the adapter writes no token-control transfer
for a zero endpoint, so the burn and mint around `TokenRegenerated` keep the
owner. `unregister` burns the token and sets the entry's expiry to the block
time; a root renewer can then revive the entry with `renew`, which leaves it
held with no token, as a reservation is.
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L243-L258 @ ens_v2_sepolia_20261001@07e55a05) (upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L227-L238 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L517-L546 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L578-L588 @ ens_v2_sepolia_20261001@07e55a05)
The registry burns nothing when an entry's expiry passes, so the row keeps its
owner past `expiry`; a reader applies `expiry` at the block it serves. The
registration, release and expiry events the adapter restates when a name's
path changes or expires are not registry logs and write nothing here, so the
row follows the contract and not the name: an entry under a released ancestor
keeps its row. An entry first seen through a log that names no owner has
`status=unknown`; a transfer seen before its registration still names the
owner. A table constraint keeps `owner` null unless `status=registered`.

`project_ens_v2_registry_parent` has one row per `(chain_id, registry)`: the
`parent` registry and `raw_label_hex` the registry last announced with
`ParentUpdated`, and `parent_entry_key`, the entry that label has in the
parent, which is the entry `findOwner` reads. A WrapperRegistry gives its root
roles to that entry's owner.
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L311-L314 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/WrapperRegistry.sol:L273-L287 @ ens_v2_sepolia_20261001@07e55a05)
A cleared parent stays a row with null `parent`. The table does not say which
registries are WrapperRegistry instances; that needs implementation evidence
this family does not keep. The permission reader joins retained declared-factory
origins and uninterrupted known implementation history at the same publication,
then derives the parent entry owner and that owner's parent-registry approvals
from these F16 rows and F9. It adds no Project rows or child fanout; see
[permission semantics](api-v1.md) and [recognition narrowing](upstream.md#wrapperregistry-permission-history).

Both tables are journalled and undone like every family. Schema-migration
`20261005140000_project_ens_v2_registry_entries.sql` adds them to an existing
phase schema; they start empty, and the content-hash rotation that ships with
them rebuilds the families.

### Event counts

F20, `project_event_count`, keeps per chain, anchor, namespace and event kind
the number of events at or below the family marker's block that an event read
of that anchor counts. The anchor kinds follow the arms of the resolver event
read (`crates/storage/src/history/resolver_source.rs`):

| `anchor_kind` | An event is counted for `anchor` when |
| --- | --- |
| 0 | `anchor` emitted it |
| 1 | it is a `ResolverChanged` another contract emitted, setting the pointer to `anchor` |
| 2 | it is a `ResolverChanged` another contract emitted, moving the pointer from `anchor` to another resolver |

So the kind 0 rows of an address are what `GET /v1/events?contract_address=`
counts for it, per namespace and kind, and the three kinds of a resolver add up
to what `GET /v1/events?resolver=` counts. The rows hold every event kind,
product kind or not. A count of zero has no row. A sum of these rows is exact
with no cap. The row count those reads ran before, and still run when the
counts cannot serve them, is exact up to 10,000 rows only.

An event is counted under the predicate those reads apply, built from the same
code (`crates/storage/src/history/count_contract.rs`):

- It is `activated`, its row and its block's lineage are `canonical`, `safe` or
  `finalized`, and it has a block. An event without a block is never counted,
  because every read a stored count serves is bounded by a published block.
- It is not a registrar surface snapshot, a token-state-absent `ExpiryChanged`,
  a derived NameWrapper mint transfer, a registry-read copy, an ENSv2 pointer
  restated at its token's `TokenResource`, or the second row of a proven
  adjacent address pair ([History](#history)).
- Of a registry-fallback handoff's copies, the anchor counts the copy with the
  least identity among the copies its own read admits in the event's
  namespace. The copies of one handoff come from one log, so they share the
  chain, block, emitter, namespace and kind.

Each family block adds the counts of the events in its range after the prior
marker's block and journals each touched key's before-image, so an undo
restores the counts with the other families. A step that touches more than
10,000 keys logs a `WARN` with the chain, block and key count. A rebuild's
ranges write no counts, and its reset deletes the chain's. Its
[composition pass](glossary.md#composition-pass) builds them once, at the pass
block, in the event count stream, from the statement a block counts its own
range with. That statement decides an event from the event itself, its own
block's lineage row and events of the same block (the address pair and the
handoff copies), so the counts over every block up to the pass block are the
sums of its counts over block spans. The stream reads the events once: per
block span it writes the span's per-key counts into the work table
`project_compose_event_count_work`, then per key partition it deletes the
chain's stored counts of the partition and inserts the span counts summed.
It splits as the catalogue build does
(`--project-families-compose-block-spans` and
`--project-families-compose-key-partitions`), runs under the build's
`work_mem` option, logs each partition it commits with its rows and time, and
clears its work table at its last partition. So once the stream ends a key no
event counts has no row.

The address-pair rule reads the contract rows of the event's own manifest
(`manifest_contract_instances`) and the proven resolver generations in
`count_contract.rs`, so a stored count keeps the decision they gave when its
block was counted. An edit of the proven generations rotates the projection
content hash, so the redo it requires counts again. Manifest synchronization
replaces a manifest's contract rows in place when its file changes under the
same version (`crates/manifests/src/schema_v2.rs`). Such an edit changes the
reads at once and leaves the stored counts stale until a full-range Project
redo.

The table is journalled and undone like every family. Schema-migration
`20261104130000_project_event_count.sql` adds it to an existing phase schema
empty, and the projection content-hash rotation that ships with it rebuilds the
families.

The `/v1/events` reads that only an emitting contract anchors, and the registry
overview's `counts.events` on the current position, serve the sum of the key's
rows as `total_count` (`crates/storage/src/history/stored_count.rs`). A read is
served from the counts only when every filter it carries is a column of the
key: no record key, no block or timestamp window, and no resolver with a
different `contract_address`. Inside the page's own read transaction, the
API's role must hold `SELECT` on the table, and each chain's family marker must
be servable and stand at the block the read is bound to. A marker that is
servable under this build's projection content hash stands over blocks that
build's families counted, block by block or in a rebuild's composition pass,
so a servable marker never stands over an unfilled table. Any other read counts its rows,
exact up to 10,000 ([history collection filters](api-v1-routes.md#history-collection-filters)).

A block counts a row in the row's own block range only, as the row stands when
that block is applied, so the stored counts rely on Interpret never changing a
stored row's `consumer_visibility` in place: its upsert's conflict clause
updates only `canonicality_state` and `observed_at`, and refuses a row whose
visibility differs
(`crates/interpret/src/write/normalized.rs`), and a redo that re-derives a block
forces Project's own undo and replay of it. A writer that updates visibility in
place would have to touch the counter too
(`crates/project/tests/families_event_counts_visibility_guard.rs`).

### Publication and resumption

ProjectPhase invokes the family runner directly. One run applies or undoes at
most 256 blocks by default (`--project-families-max-blocks`, or
`BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_MAX_BLOCKS`). A run with remaining work
records its committed progress and continues in normal mode. The operator redo
command uses the same machinery, preserving its attempt and frozen replay
target across bounded continuations. `recompute-flags` belongs to Interpret;
its ordinary downstream Project redo uses this path.

The batch prelude checks the phase lock, heartbeat and storage capacity. Its
write estimate derives from the preceding family's reported row count and is
not a storage reservation. Long runs retain durable marker progress between
blocks or ranges. Cancellation rolls back uncommitted work; a commit already
in progress may finish. Restart uses the committed marker and repair record.

Before work, Project captures the Interpret/Project input token with a bounded
read. Each publication transaction locks the planned family marker and repair
record, checks the expected generation and repair attempt, and requires the
canonical predecessor and target block. It rechecks the interpreter content
hash, redo state and family input revision. A mismatched revision or overlapping
Interpret repair fails the run. Active manifests come from the run's admitted
manifest input and are selected at each block; the marker records that set.

The transaction journals each changed row's before-image and the prior marker,
writes the changed keys and derived state, and advances the marker sequence.

A statement that carries a block's journal entries, row keys or rows binds them
as JSON arrays of at most 16 MiB of text each, and runs once per array, in
order, on the block's transaction. PostgreSQL refuses one jsonb array whose
elements take more than 268,435,455 bytes once stored, which a block with a
very wide expiry window would otherwise pass. A journal call that names one
family key twice is refused before its first statement.
Conflicting duplicate deliveries of one event identity keep the first in
canonical order and increment the anomaly metric. The normalized input table
already enforces unique event identities.

A family failure leaves the committed prefix in place and fails Project.
The supervised runner retries with backoff, including family data-integrity
failures; a one-shot redo returns the failure and leaves repair unfinished for
an explicit rerun. The failure is not converted into a successful publication.

A block whose write PostgreSQL refuses for the value itself is not retried.
The transaction rolls back with that value still first in line, so a retry
would meet it again at the same head. Two shapes are refused this way:

- a string with a NUL byte or invalid UTF-8 (SQLSTATE class 22, data
  exception)
- a record key longer than an index row may be (SQLSTATE class 54, program
  limit exceeded).

A text record or reverse name read from the resolver over RPC never reaches
the first shape. A returned value with a NUL byte is a failed call, the same
outcome as a malformed return: no value is written, the failure is counted, the
selector waits out the failed-call retry delay, and the block publishes
([follow-only hydration](#follow-only-hydration)).

The runner marks that chain's Project row `failed`, with PostgreSQL's message
in `last_error`, and that chain's supervisor stops with a data-integrity error.
A one-shot redo stops with the same error. Nothing is dropped. The family
marker stays before the block, or before the range in a bounded rebuild, and
the chain's last publication is kept. The API serves it only while it is within
the [publication lag tolerance](glossary.md#publication-lag-tolerance) of the
chain's stored head, one block by default. The stop itself leaves that head
where it is, but a stop during catch-up already has it further ahead. A restart
moves it too, because the runner runs Ingest to the source's head before Project
meets the block again. That chain's reads then answer `409 stale` until it
recovers.

A runner stays up when a chain stops this way, even when it was the only chain.
The other chains keep running, and the runner keeps serving its metrics until
it is stopped. There is no restart loop. Stop the runner and start a build that
stores or explicitly skips the value once one is deployed. That stop exits 0,
because the failure was already reported.

The runner recognises these failures by PostgreSQL's English message text, so
it assumes the server's `lc_messages` is English. Under another language the
failure is retried as before.

Verified lookup captures topology, inventory, participating publications and
real manifest provenance in one snapshot. After RPC, the guarded ledger writer
locks and checks that captured state and overlapping Interpret/Project redo
state through its transaction. A family advance, reset, changed manifest or
new overlapping repair refuses both insert and clear; an ordinary Project
progress/status update alone does not. See
[verified lookup storage](storage.md#verified-lookup-storage).

### Bounded rebuild ranges

A rebuild (a first build, or a rebuild after a content hash change, a redo
below the kept journal or an orphaned lineage) applies its work blocks at or
below a switch point several to a transaction, in [rebuild
ranges](glossary.md#rebuild-range). The switch point is the chain's safe block
minus 5, read from `chain_heads` once per run, or 256 blocks below the target
when no safe block is published. Work blocks above it, and the target, which
completes the rebuild, go one to a transaction as above, so a reorg near the
head still undoes single blocks. The switch follows the safe block, not the
finalized one, by the product owner's ruling; a safe block is not final, and a
reorg whose fork point lies inside a range undoes that whole range and replays
from its predecessor. The first range after the rebuild's reset holds one work
block. After each range commits, the next asks for twice the blocks that range
actually applied, which after an event-cap cut is fewer than it asked for; a
later run that resumes the rebuild starts by asking for its whole remaining
budget. A request is capped at 1,024 work blocks and at what the run's budget
has left, since each block counts against the budget: under the default budget
of 256 blocks a run the budget is the binding cap, and 1,024 binds only when a
run's budget is larger. A range also ends at 4,096 events by default
(`--project-families-max-range-events`, or
`BIGNAME_PHASE_RUNNER_PROJECT_FAMILIES_MAX_RANGE_EVENTS`), counted per block
before duplicates are dropped: it ends before the block that would take it past
the cap and always holds its first block, so a first block over the cap is a
range of its own. A range opens with its first block as a single block does,
passing the fences above once and reading that block's lineage row, then reads
the remaining blocks' lineage rows in one statement and their event counts in
another. For the blocks it keeps it reads the events, surface bindings and
resolver activations in one statement each, grouped back by block: events are
ordered and taken once per `event_identity` within their own block, and each
block takes its own active manifest set. Before folding it loads, once per
table, the rows the blocks' events and prefetched bindings and activations
name; a row a reducer finds only while folding is loaded then. It folds the
blocks one at a time through the same reducers, each block seeing the families
as the blocks before it left them. The eight reads that go to a family table
mid-fold also see the rows the range changed and has not written yet: the name
candidates, registry-only candidates, retained grants and predecessor releases
of F1's binding candidates, F3's stored classifications, the lease candidates
and unnamed registrar rows of name decoding, and the lifecycle rows of F13's
registrant fold. The classification read adds the resolvers the range stored;
one the range removed still comes from the table, but with no candidate left it
gets no row, as block by block. A block classifies resolvers and reads a name's
current binding at its own height. The range then writes once, advances the
marker to its last block still in `bootstrap_pending`, prunes and commits: one
generation.

A range applied before the rebuild's [composition
pass](glossary.md#composition-pass), which the repair record says by an unset
`composed_block`, writes the family rows only. It composes no name summary,
lookup row, history catalogue row or address index, and it journals nothing,
not even the prior marker. Nothing serves those rows while the marker is
`bootstrap_pending`. Before the first generation that is not such a range (a
work block above the switch point, or the target), the rebuild runs the pass:

- A fenced transition moves the repair record to `composing` and lists, once,
  every name the incremental path would have named for those blocks in the
  work table `project_compose_name_work`, numbered in `COLLATE "C"` order. The
  names come from the surfaces, the base families and the activated
  interpreted events at or below the marker's block, never from the journal.
  Nothing writes the families until the pass ends, so the list stays the one
  its beginning found.
- Chunks then compose, at the marker's block and with the manifest set the
  marker recorded, the listed names by number, then every address index key.
  Each names chunk marks its work list rows composed and keeps each composed
  name's current address relations on its row.
- The last stream builds the history catalogue once, from set-based
  statements, in steps: the keys the work list and the events reach, one scan
  of the events per block span, resolver edge discovery, the sources, the edge
  bounds, then the name and resource address memberships, each step split
  into key partitions (`hashtext(key)` under a power-of-two mask). Each
  partition deletes its own rows and writes them again. A step reads an
  earlier step's rows only once all of that step's partitions committed, and
  it never reads a composed row. The build starts only when every work list
  row is composed. The spans and partitions are run options, with the
  `work_mem` of the build's transactions. The range event cap above does not
  bound the build. The record's cursor names the last
  partition committed with the split and the Postgres server version, and a
  run with another split or another server version refuses to continue the
  build. The work table `project_compose_history_work` holds the keys and
  their per-span partial aggregates.
- Each chunk and each partition is one transaction fenced on the marker, the
  input revision and the record's stream and cursor, and counts as one block
  against the run's budget, so a run stops between chunks and the next
  continues from the record's cursor. After the pass's 1st, 2nd, 4th, 8th and
  later powers of two of chunks, counted on the record across runs, the pass
  refreshes the planner statistics of the tables it composes. The build also
  refreshes each table it writes after a step's last partition.
- A fenced transition ends the pass, which also counts as one block of the
  budget. The record returns to `rebuilding` with `composed_block` set to the
  marker's block, the work list and the build's work table are dropped, and
  one marker journal row under
  that block, marked `families_journalled: false`, ends the undo journal there.

The runner continues a run that spent its budget on chunks or the pass's end
alone, as it continues one that applied blocks.

Every later generation (the single blocks above the switch point, a range
formed after the pass because the switch point rose between runs, and the
target) composes and journals as a block always did. A rebuild with nothing in
a range sets `composed_block` to -1 and composes block by block from the start.

An undo takes a range formed after the pass back at once, so undo to a block
inside it stops on the range's predecessor. An undo that would reach at or
below the pass block finds the journal ended there and rebuilds instead, since
the generations below it kept no before-images. That needs a fork point at
least 5 blocks below the safe block. The family tables, and the marker apart
from its generation, equal applying the same blocks one by one
(`crates/project/tests/families_range.rs`,
`crates/project/tests/families_compose.rs`, and every test's rebuild
comparison, which rebuilds both ways). The undo rows and the generation count
differ by design. Redo replay and live follow stay one block to a
transaction.

### Ordering and undo

Events fold by block, transaction, log, semantic event priority, and the
[emission ordinal](glossary.md#emission-ordinal) within an adapter write batch.
The stable event identity breaks remaining ties; generated database IDs do not
determine protocol event order. Incremental, undo/replay and rebuild use the
same reducers and ordering.

Undo rows are kept back to the lowest of: 256 blocks below the family marker,
the chain's finalized block, its safe block, and the block an active repair
still has to undo to or replay from. Without a finalized and a safe block
nothing is pruned. A rebuild range formed after the composition pass journals
as one entry under the range's last block. The ranges before the pass journal
nothing, and the pass's marker row ends the journal at the pass block.

A Project redo undoes the families from their journal down to the block before
the redo range and replays them to the frozen replay target. A marker left on a block
that is no longer readable is undone the same way. A redo below the kept
journal, a completed operator redo attempt the families never saw, or an explicit reset rebuild clears the
families and rebuilds them from the blocks that carry events or surface
bindings or start or stop a resolver activation, so a rebuild visits every
block the normal path writes a binding candidate in. So do families whose marker records a content hash
other than the running binary's, so a partially completed older build cannot be served by the new binary. An undo journal the families refuse, such as one whose prior
markers form a cycle, does not trigger a rebuild: every run that needs it
fails with a data-integrity error and changes nothing, and the Project run
fails and is retried, until an operator runs a rebuild or a redo below the kept
journal. That is deliberate: a
malformed journal is a defect to look at, not state to rebuild over silently.
Required redo stamps can advance the attempt generation several times before
Project begins: Live stamps the orphaned suffix, Interpret can extend it, and
begin advances it again. Their durable range unions all pending invalidation;
these generation gaps alone do not require resetting families. A shallow
required reorg uses the retained undo journal and replays canonical input.
The runner preserves the requested invalidation separately from the execution
extent, so a bounded undo can truthfully report the predecessor below the
request, and replay can reach the standing publication above its end. A rebuild
uses an extent beginning at zero and visits only retained work blocks. The
requested bounds, rather than those expanded execution bounds, select the undo
floor on restart.
The repair record describes the latest of these: its
attempt, reason, trusted base, replay target, state (`undoing`, `replaying`,
`rebuilding`, `composing` or `complete`), the block a rebuild's composition
pass composed at (`composed_block`), and, once done, the marker, generation and
input content hash it completed with. A rebuild is `composing` while its
composition pass runs, with the pass's stream, cursor and chunk count. Each transition
commits with the work it describes: the reset commits with the rebuild's
intent, the last undo with the move to replaying, each pass chunk with its
cursor, and the final replayed or rebuilt block with the completion. The names
stream is the exception. Its chunks run on one or more workers
(`--project-families-compose-workers`), and each marks the listed names it
composed in its own transaction, so the stream keeps no cursor. Each worker
takes the family marker in share mode, so the chunks overlap, and a reset or a
block waits for every chunk in flight. The pass's coordinator counts each
committed chunk in a short transaction of its own, and moves to the next stream
only once every worker has returned and no listed name is left uncomposed. A
names chunk leaves each lookup name's serving resource unset. The lookup
inventories stream, after the record id stream, composes each served
resource's inventory and sets the serving resource of the names whose chunk it
is. A names chunk writes each of its names' address listing rows and decides no
registration lead, since one (address, resource) group's rows can lie in
several workers' chunks. The leads stream, right after the names stream, sets
`registration_lead` per key partition of the addresses, with the rank the
incremental path's lead step uses. So no names chunk writes a key another chunk
writes, and the families are the same whatever the worker count. The pass runs
its streams in this order: names (`compose_stream` 0), leads (7), child
listing parents (5), record nodes (1), record ids (2), lookup inventories (4),
event counts (6) and the history catalogue build (3). A value keeps the
meaning a build that wrote it gave it. Nothing reads the lookup names in that
window: a rebuild's reset leaves the family marker pending until its completing
block, and every lookup, reverse and family name read answers the publication
unavailable until then. A redo
whose undo would reach at or below `composed_block` rebuilds. A run that stops between blocks is resumed by the next. Each
start of a Project redo moves the Project row to a new redo attempt, so a
rebuild records the attempt it began under. When the runner reruns an
interrupted redo with the same requested range while the Project row still records the
running binary's [projection content hash](glossary.md#projection-content-hash) (no other hash and no manifest or
authority invalidation marker in between), keeping its saved progress, a rebuild the attempt just before it left is
carried over to the new attempt and resumes from the family marker, provided
its input revision is unchanged and the families were written under this
binary's content hash. One carried over during its composition pass continues
the pass from the record's stream and cursor, in the names stream from the
listed names not yet composed, and one carried over after it keeps
`composed_block`. Otherwise, including a rerun over another range, a
skipped attempt, an invalidation or a moved input revision, the redo rebuilds
from the start. A
redo retried after it completed is recognised only while the marker, its
generation and the content hash still match. A rebuild refreshes the planner
statistics of the family tables after 1, 2, 4, 8, ... generations (single
blocks or rebuild ranges) committed since its reset, counted across runs from
the generation the reset recorded. Because a range is one generation, a
rebuild in ranges refreshes after more blocks than one block by block. With
the default 256-block budget, no event-cap cuts and work still below the
range switch, the first run commits nine generations (1, 2, 4, ..., 128 and 1
blocks) and each later run one, so the fifth refresh (after 16 generations)
lands after 2,048 work blocks and the eighth (after 128) after 30,720.

The Interpret tables a rebuild reads are not part of that refresh. The phase
runner analyzes those that can grow large before the rebuild starts, when they
have no statistics
([deployment](deployment.md#the-runner-analyzes-projects-tables-when-they-have-no-statistics)).

### Validation boundary

Permanent tests exercise actual normalized inputs, family publication, endpoint
composition and undo/replay. The end-to-end corpus compares all registered
family tables and exact name/subname endpoint state between incremental and
rebuild runs. Hydration has separate follow and replay tests, since live
provider observations are not deterministic rebuild inputs. This source/test
acceptance does not replace real-scale latency and operational rollout gates.

## Index baseline

Indexes follow measured serving queries. Baseline access paths cover exact-name
identity, address relation membership and pagination, parent-child collections,
resource permissions, resolver identity, record-inventory boundaries, primary
claim tuples, normalized-event history, and phase lineage/head selection.
Adding a compact route may justify another measured index; it does not create a
new truth family.

## Ownership

- Interpret owns identity, discovery, normalized input, admission and its
  diagnostic evidence. Adapters supply protocol interpretation behavior.
- Project owns the family reducers, derived indexes, name summary, historical
  child-registration membership, hydration overlays, marker, journal and repair
  record. All production schema-v2 projection readers use this publication.
- API reads admitted projections, normalized history and request-scoped lookup
  output. Raw diagnostics retain their separate unbounded audit contract.
- Storage exposes typed snapshot reads and guarded publication boundaries. It
  grants no adapter or API projection-write shortcut. GraphQL remains a separate
  compatibility contract.


---

[^bn-readme-l70]: (upstream: .refs/basenames/README.md:L70 @ basenames@1809bbc)
[^v1-l2rev-base-deploy]: (upstream: .refs/ens_v1/deployments/base/L2ReverseRegistrar.json:L2 @ ens_v1@91c966f)
[^v1-l2rev-event]: (upstream: .refs/ens_v1/deployments/base/L2ReverseRegistrar.json:L98 @ ens_v1@91c966f)
[^v1-registry-l45]: (upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L45 @ ens_v1@91c966f)
[^v1-registry-l82]: (upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L82 @ ens_v1@91c966f)
[^v1-wrapper-grace-expiry]: (upstream: .refs/ens_v1/contracts/wrapper/README.md:L69 @ ens_v1@91c966f) (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L806 @ ens_v1@91c966f)
[^v1-wrapper-grace-authority]: (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L218 @ ens_v1@91c966f) (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L221 @ ens_v1@91c966f) (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L820 @ ens_v1@91c966f) (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L828 @ ens_v1@91c966f)
[^v1-wrapper-expired]: (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L843 @ ens_v1@91c966f) (upstream: .refs/ens_v1/contracts/wrapper/NameWrapper.sol:L852 @ ens_v1@91c966f)
[^v2-events-l49]: (upstream: .refs/ens_v2/contracts/src/registry/interfaces/IRegistryEvents.sol:L56 @ ens_v2@a971bd64)
[^v2-events-l75]: (upstream: .refs/ens_v2/contracts/src/registry/interfaces/IRegistryEvents.sol:L88 @ ens_v2@a971bd64)
[^v2-iperm-l57]: (upstream: .refs/ens_v2/contracts/src/registry/interfaces/IPermissionedRegistry.sol:L83 @ ens_v2@a971bd64)
[^v2-pr-l261]: (upstream: .refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L304 @ ens_v2@a971bd64)
[^v2-pr-l351]: (upstream: .refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L363 @ ens_v2@a971bd64)
[^ensnode-legacy-text-l356]: (upstream: .refs/ensnode/packages/datasources/src/mainnet.ts:L356 @ ensnode@2017ae6) (upstream: .refs/ensnode/packages/datasources/src/mainnet.ts:L364 @ ensnode@2017ae6)
[^ensnode-legacy-revresolver-l311]: (upstream: .refs/ensnode/packages/datasources/src/mainnet.ts:L311 @ ensnode@2017ae6)
[^ensnode-legacy-revresolver-l316]: (upstream: .refs/ensnode/packages/datasources/src/mainnet.ts:L316 @ ensnode@2017ae6)

[^owner-v2]: (upstream: .refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L482 @ ens_v2@a971bd64) (upstream: .refs/ens_v2/contracts/src/registry/PermissionedRegistry.sol:L531 @ ens_v2@a971bd64)
[^owner-v1]: (upstream: .refs/ens_v1/contracts/registry/ENSRegistry.sol:L123 @ ens_v1@91c966f) (upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L71 @ ens_v1@91c966f) (upstream: .refs/ens_v1/contracts/ethregistrar/BaseRegistrarImplementation.sol:L172 @ ens_v1@91c966f)
[^owner-bn]: (upstream: .refs/basenames/src/L2/Registry.sol:L165 @ basenames@1809bbc) (upstream: .refs/basenames/src/L2/BaseRegistrar.sol:L285 @ basenames@1809bbc) (upstream: .refs/basenames/src/L2/BaseRegistrar.sol:L321 @ basenames@1809bbc)

## Published lookup state

The indexed part of `POST /v1/lookup` uses a Project-owned serving slice in the
existing family publication. The shared explicit-publication name compositor
returns stable name decisions, current owner/manager relations and deadlines.
The shared inventory compositor returns a known inventory or absence, small
metadata, selected keys and the typed positive/negative inputs it consulted.
Neither compositor loads a serving marker, opens a second snapshot or calls a
provider. Project supplies its upcoming publication and the ordinary record
reader supplies its admitted publication to the same inventory selector.

Lookup captures name work before summary clocks are consumed, reuses the shared
resolution-path work, and refreshes after the other derived families and before
the marker advances. An inventory reads a resolver's classification object and
unsupported reason in every state, and its manifest only while it is supported.
So a classification change refreshes the inventories that depend on the
resolver whenever one of those fields changes, but not for a manifest change
between two unsupported rows. Text hydration re-derives a resolver's keys only
for a classification change with a supported side. It adds no range boundary. Only changed rows enter the
existing first-before-image journal. Resource inventories are shared by aliases
and retained only while referenced. The factored tables and indexes are detailed
in [storage](storage.md#published-lookup-state).

A later admitted `RegistryCreated` announcement also refreshes names mounted
below that registry: factory origin alone did not prove that the registry was
initialized. This can change a stored unsupported path into a retained resolver
without any name, pointer or record write in that block. It uses the existing
physical-registry selector and publication transaction.
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/UserRegistry.sol:L57-L69 @ ens_v2_sepolia_20261001@07e55a05)

Resolver classification changes also refresh names that still reach a physical
ENSv2 entry after its canonical name was retired. The cached last nonzero pointer
only narrows candidates: the latest physical pointer event for that same resource
must still select the changed resolver. Explicit zero and registration resets
therefore cannot revive an older resolver through this dependency calculation.
The existing semantic classification gate excludes usage-counter-only changes.

Stored name cores omit current spelling, publication-derived timestamps and
positions, diagnostic history and unused execution topology. Per-key inventory
evidence rebuilds key lists and provenance without copying the full record set
into every name. A mirror retains its node identity and joins current rendered
spelling at read. Primary claims are still composed from the reverse families.
Manifest changes use the existing phase input invalidation and full runner
adoption; canonical repair, undo, redo and reset use the existing Project authority.
Verified/provider behavior and final request generation revalidation are unchanged.

## Canonical registration lifecycle

Composition retains a registration instance independently of its live control and resolver path. A post-cutover ENSv2 reservation does not surrender its canonical schedule when the interpreter emits RegistryPathExpired. The retained lifecycle facts select its origin, actual expiry, configured grace and explicit terminal evidence. Renewal/claim/replacement and name reassociation preserve their separate meanings. Public registration handles retain the existing lease/migration rules. Explicit unregister keeps the scheduled dates while terminating the instance.

Topology and TokenResource registration snapshots carry `derived_from=registry_state`. They can refresh a retained schedule but do not start a new origin, even when the snapshot retains the original `source_event=LabelRegistered`. Actual label allocation starts an instance. Claiming a live reservation and regenerating its token retain that instance. Composition separately retains the latest named grant/reservation/reattachment position. Reattaching A after B selects A through expiry and release without resetting A's original start. Nameless renewals, lapses and clock-generated path expiry do not change this association.

All public registration coordinates come from that canonical allocation or a proved ENSv1 lease continuation. Composition explicitly records whether it has a public identity so detail and nested lookup cannot fall back to a different control resource. A new ownerless reservation without a qualifying grant omits its public handle/start and removes another allocation's lapsed-holder metadata, even when ADR 0007 still selects that older control tombstone. The October 8 rule supersedes the September 26 registration presentation rule, preserving control, resolution and permission selection.

The publication clock evaluates active/expired/released/unregistered once for every consumer. The name summary stores numeric grace_ends_at and the next canonical lifecycle boundary: E and G for ENSv2, E and G+1 for ENSv1/Basenames, E+1 for an emancipated or locked wrapper-only finite expiry. A plain wrapped wrapper-only name has no lifecycle boundary, because its holder outlives the wrapper expiry. Existing binding/wrapper boundaries remain. A time-only block refreshes summary, search and prepared lookup from the same work set. No timer is needed beyond the achievable signed chain clock, although public deadlines retain exact arithmetic.

The grace policy loads referenced registry identities in one bounded batch query and recognizes only the reviewed deployments listed in `crates/storage/src/families/control/lifecycle/policy.rs`, each by chain, [deployment epoch](glossary.md#deployment-epoch) and ETHRegistry address. A redeploy adds an entry, which rotates the projection content hash. Missing required expiry remains an integrity failure. Classified sentinels and registry-only allocations are the explicit no-expiry cases. See the [public policy](api-v1.md#expiry-and-grace).

A suppressed NameWrapped completion still reveals its verified name bytes. If this is the first readable observation after a callback unwrap, the current registry binding records the surviving registrar resource and node. Project and composed reads follow that explicit lease attachment through the existing indexed candidate columns. They do not require an earlier named wrapper binding. The token holder remains the public owner and the registry owner remains the manager. The general registrar-disclosure rule is unchanged.

Matched NameWrapper completions supply validated name and initial token-data arguments to their actual mint positions. The normalized mint keeps its TransferSingle provenance and explicit matched-completion reference, including the completion-derived registration resource. Callback transfers/burns/unwraps then run in execution order. Late completion records name evidence without repeating authority or holder powers. Full and compacted state restoration retain the effective fuses, expiry, holder and revocations. This preserves temporary real holder history without treating registrar custody by NameWrapper as public ownership.
