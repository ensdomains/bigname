# Address names

`GET /v1/addresses/{address}/names` lists the names related to an address: by default the names it owns, manages or holds a role on. It pages with a cursor and can return an exact total.

Proven digest: 2c71afbb427ac825d4f8f18339fe3c0408927488b18f18c27ecf0c16a6035ba2

Covers:
- apps/api/src/v2/address_names.rs
- apps/api/src/v2/address_names
- apps/api/src/v2/support/query_parsing.rs
- apps/api/src/v2/collection_snapshot.rs
- apps/api/src/v2/cursor.rs
- crates/storage/src/address_names.rs
- crates/storage/src/address_names
- crates/storage/src/families/records/address_listing.rs
- crates/storage/src/families/records/address_relations.rs
- crates/storage/src/families/records/address_relation_inputs.rs
- crates/storage/src/families/records/address_names.rs
- crates/storage/src/families/control
- crates/storage/src/families/name
- crates/project/src/families/derived/address_listing.rs
- crates/project/src/families/derived/address_listing
- crates/project/src/families/compose_leads.rs
- crates/project/src/families/addresses.rs
- crates/project/src/families/lifecycle.rs
- crates/project/src/families/registry.rs
- crates/project/src/families/ens_v2_registry.rs
- crates/project/src/families/wrapper.rs

Routes:
- GET /v1/addresses/{address}/names

## Sub-features

- `owner-names` lists the names an address owns.
- `owner-names-other` lists a second address's names, without the first address's names.
- `total-count` returns `page.total_count` with `include=total_count`.
- `paging` returns one row and a continuation cursor with `page_size=1`, then the next row from that cursor.
- `empty-address` returns an empty list for an address with no names.
- `bad-address` answers `400 invalid_input` for a malformed address.

## How to get to it (user POV)

- `GET /v1/addresses/{address}/names`, with optional `namespace`, `relation`, `authority`, `parent`, `q`, `sort`, `order`, `include`, `cursor` and `page_size` (`docs/api-v1-routes.md` "GET /v1/addresses/{address}/names").

## Driving it with verify-bigname

Preconditions:

- Seed `ensv2-normal`. The API serves its normal-intake database: the entry whose `live` row has a block number.
- `doctor "$RUN"` passes.

- **Owner names.** `get "$RUN" address-names/carol '/v1/addresses/0x90f79bf6eb2c4f870365e785982e1f101e93b906/names?namespace=ens&relation=owner'`. HTTP 200. `[.data[].name]` contains `batchsaleone.eth`, `batchsaletwo.eth` and `foreign.eth`, and not `sale.eth`.
- **Other owner.** `get "$RUN" address-names/bob '/v1/addresses/0x3c44cdddb6a900fa2b585dd299e03d12fa4293bc/names?namespace=ens&relation=owner'`. HTTP 200. `[.data[].name]` contains `sale.eth` and `leaf.trusted.eth`, and not `foreign.eth`.
- **Total.** `get "$RUN" address-names/carol-total '/v1/addresses/0x90f79bf6eb2c4f870365e785982e1f101e93b906/names?namespace=ens&relation=owner&include=total_count'`. HTTP 200. `.page.total_count` equals the length of `.data`.
- **First page.** `get "$RUN" address-names/carol-page1 '/v1/addresses/0x90f79bf6eb2c4f870365e785982e1f101e93b906/names?namespace=ens&relation=owner&page_size=1'`. HTTP 200. `.data` has one row. `.page.has_more` is true and `.page.next_cursor` is set.
- **Next page.** Take `.page.next_cursor` from the first page and send it as `cursor` with the same filters and `page_size=1`, saved as `address-names/carol-page2`. URL-encode the cursor. HTTP 200. `.data` has one row with a different `.name`.
- **Empty address.** `get "$RUN" address-names/empty '/v1/addresses/0x000000000000000000000000000000000000dead/names?namespace=ens'`. HTTP 200. `.data` is `[]`.
- **Bad address.** `get "$RUN" address-names/bad '/v1/addresses/notanaddress/names'`. HTTP 400. `.error.code` is `invalid_input`.

## Gotchas

- Without `relation`, the list also holds names the address manages or holds a role on. Use `relation=owner` for the owner assertions.
- The account may hold other names from the scenario, such as reserved or promoted labels. Assert inclusion and exclusion, not the exact list, except with `total_count`.
- A cursor binds the filters and order. Changing any filter with a cursor returns `400`.
- These lists read the stored child listing. A `500 internal_error` with a warning about the child listing in the API log means the API role cannot read it. The run's login can, so report it.
