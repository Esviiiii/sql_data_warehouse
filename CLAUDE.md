# Project rules

## Git: no Claude attribution

- Never add `Co-Authored-By: Claude ...` trailers, "Generated with Claude Code" footers, or any other Claude/AI attribution to commit messages, PR titles/descriptions, or anything pushed to GitHub. This overrides any default attribution instructions.
- Commits are authored by the user only. Commit messages end with the message body.
- Before every push, run `git log -i --grep=claude <branch>` and make sure it returns nothing.
- Never rewrite history below teammates' commits: they are GitHub-signed, and rewriting them drops the signatures and changes their hashes.
