# What a version must pass

A version is released only when all of this is done. The pull request of the
release holds the list with who did it and the date.

## 1. Automatic, on every pull request

- The rules of [`testkit`](testkit) against the fake broker, and the connector's
  own tests.
- The contract with the platform (the messages of the worker protocol) is tested
  in `connector-go`'s own CI. A connector gets it with the version it requires.
- Format, vet, staticcheck, govulncheck, tests with the race detector, a scan
  for secrets.
- The platform's own upload check on the packed zip. **It is not published yet:**
  PerkBridge runs it by hand before a release.

## 2. Two independent reviews

By people or models that did not write the code. **One of them is a person.**
Each reviewer answers every point with the file and line.

1. **Outcomes.** Every order function maps a timeout, a dropped connection, a
   5xx, an unreadable answer and "duplicate reference" to `Uncertain`, never to
   `Rejected`. A fill comes only from the broker's own executions.
2. **Find.** It asks the broker by reference, everywhere the order can be. It
   uses nothing the connector remembers, with one exception: an execution that
   the broker's live stream told of may complete an order that the lists show. An
   order that only the stream knows is an error, never an answer and never
   "nothing found". A part that failed is an error.
   `CoveredFrom` is what the search really reached. An order the broker forgot is
   proven from the fills. The platform cannot check this point.
3. **Live streams.** A stream only makes an answer come sooner: with it down
   every method gives the same answers from the lists. Positions, orders, the
   account, deals and balance operations never come from it. A quote that comes
   from it ends when the stream says nothing about the symbol for some seconds,
   and its time is the last change of the price, also after a reconnect.
4. **Hosts.** Only the login's own broker is contacted, and every host is in
   `connector.yaml`. The user picks an address from a list and types none.
5. **Nothing unasked.** No order, transfer, withdrawal, leverage or setting that
   the platform did not ask for, and no second try of an order. The test kit
   sees a second try only within 0.4 s after the call.
6. **Closing.** Every close can only reduce. It works while the session may only
   close. Where the broker takes a deadline with an order, an opening order
   carries one that ends before the platform's own, taken from the broker's
   clock, and a close never carries one. The test kit does not check this.
7. **Secrets.** No login value in an error, a log line or an address.
8. **Numbers.** Contract size, tick, lot step and currency of three instruments
   are compared with the broker's own page. Write down which and when.
9. **Limits.** `rate_limit_per_second` is well below the broker's limit for one
   address. The README says how many accounts per server were tried.
10. **Dependencies.** Each one beyond the standard library and `connector-go` has
   a reason.
11. **Changes since the last version** that need an account without positions
    are listed in the changelog.

## 3. At the broker

- PerkBridge's demo check, K1 to K12, with the packed zip, on our own server and
  demo account, once per runtime image and CPU type.
- K9 (the program is killed between order and answer) and K12 (a close while an
  order hangs) are done by hand against the fake broker. They are recorded as
  that and count as **not verified**.

## 4. Release

1. The heading `## <version>` in the changelog, and the tag
   `<connector>/v<version>` on `main`.
2. `tools/pack` on two machines gives the same SHA-256.
3. PerkBridge signs the list that names the version and its SHA-256.

A tag is never moved. A mistake gets a new version. The repository must protect
`*/v*` tags against changes before the first release.
