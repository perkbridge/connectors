# PerkBridge connectors

Broker connectors that PerkBridge writes, reviews and releases for
[PerkBridge Connect](https://perkbridge.eu). Each one runs on your own server and
talks to your broker with your own key.

| Connector | Broker | State |
|---|---|---|
| [`bybit`](bybit) | Bybit, USDT perpetual futures | tested against a fake broker, not released |

PerkBridge is not affiliated with these brokers, and they do not endorse this
code. Whether you may trade at a broker where you live is between you and the
broker.

## What is here

- One folder per broker: one Go module, one program.
- [`testkit`](testkit): a fake broker with faults, and the rules every connector
  must keep. It needs no broker account and no key.
- [`tools/pack`](tools/pack): builds the zip of a release from its tag.
- [REVIEW.md](REVIEW.md): what a version must pass before we release it.

Want a connector to another broker? You can write your own and upload it without
this repository: see [connector-go](https://github.com/perkbridge/connector-go).

## Check a release yourself

Every release is a zip of the source, tagged `<connector>/v<version>`. Build it
again and compare the SHA-256 with the one that PerkBridge Connect shows:

    git clone https://github.com/perkbridge/connectors && cd connectors
    git checkout bybit/v1.0.0
    cd tools/pack && go run . -connector bybit -version 1.0.0

## Develop

    ./check.sh           # everything the pull request runs
    ./check.sh testkit   # one module

A new connector starts with the test kit: translate the broker's API to
`testkit.Broker` in a test, and `testkit.Run` runs every rule against your
connector. [`testkit/internal/sample`](testkit/internal/sample) is a complete
small example of both sides.

**Never commit a broker key**, not even a demo key. No test here needs one.

## License

Apache 2.0, see [LICENSE](LICENSE). A connector that you change is your own
connector, without the "PerkBridge verified" badge.
