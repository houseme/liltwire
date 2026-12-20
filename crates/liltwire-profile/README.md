# liltwire-profile

[中文](README.zh-CN.md) · [Contract tests](tests/profile.rs)

Use ProfileStore::memory for local tests or pass one shared liltwire-storage pool to ProfileStore::database with fjall, redis, postgres or mysql enabled. Budget connection limits across all instances, reserving administrative and failover capacity. Read only from an async service.

A player is (region, realm, user). Verify the account against trusted identity before returning data. Each profile:region:realm:user value is a versioned Postcard record. Schema 1 reads with empty attributes and migrates on the next conditional update. Create at revision 1 with None, then increment by one with Some(previous). Ownership and creation time are immutable. No profile cache is used. Pass an independent, trusted watermark to get_at_least to detect rollback across restarts.

The characters:account index holds up to 128 characters and one recoverable creation intent. On interruption the next creation or listing publishes that intent, indexing only the verified owner. Losing an ownership race clears the intent without consuming quota. Listing checks ownership and returns up to 64 profiles after an exclusive cursor. Pages are not snapshots. On false, reread and recompute. After timeout reconcile the saved revision and contents before retrying. Store::update retries a pure closure up to 32 times on contention only.

## Local example

[Compare profile revisions](examples/edit_character.rs) · [Testing and load guide](../../docs/en/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-profile --example edit_character
```
