## Blizzard notes

The hub is cracking under the strain of FrostByte's attacks! Santa's helpers are so
stressed that orders are no longer set in stone, and the sleighs now make multiple stops.
Just like in Chimney Rush, expect new errors from the hub.

**Multi-drop orders.** Some sleighs make several stops: their payload has a `drops`
list. Each drop is acknowledged on its own, with `"drop": <index>` added to the body and
this checksum:

`checksum` = SHA-256 hex of `"<prev>:<item_id>:<index>:<drop>"`, where `<drop>` is that
entry of `drops` serialised with sorted keys and no whitespace, and `<prev>` is the run
nonce for drop 0, or the `receipt` returned when the previous drop was accepted.

