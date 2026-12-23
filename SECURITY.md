# Security

A mistake in a connector can cost money, so please tell us in private first:
open **Security > Report a vulnerability** in this repository. If that button is
not there, open an issue that says only that you have a security report, without
any detail, and we give you a private way. Never send a broker key.

Report anything that could

- show or send a login to somebody else,
- send an order, a transfer or a setting that nobody asked for,
- send an order twice, or say "refused" for an order that is live,
- open or turn a position when it should close one,
- make a release differ from its tag.

We answer within three working days. When a released version is unsafe we take it
back in the signed list that PerkBridge Connect reads: accounts that run it are
told, and are not stopped.

The newest released version of each connector gets fixes.
