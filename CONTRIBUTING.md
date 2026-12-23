# Contributing

Issues and pull requests are welcome. PerkBridge reviews, merges, tags and signs.

- Run `./check.sh`. A change of behaviour needs a test that fails without it.
- Sign off each commit (`git commit -s`) with the name and address you commit
  with. You state with it that you may give us this code: the
  [Developer Certificate of Origin](https://developercertificate.org/). Rebase
  instead of merging `main`: a merge commit needs a sign-off too.
- A connector uses the Go standard library and `connector-go`. Another
  dependency needs a reason in the pull request.
- No broker key, no account number and no customer data, in code, tests, logs or
  issues.
- [REVIEW.md](REVIEW.md) is what your change is read against.
