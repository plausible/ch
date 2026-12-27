# GitHub Issues

Use `gh` in the Ch checkout. Before creating the first issue in a session, run `gh repo view --json nameWithOwner`. If the target differs from `plausible/ch`, confirm the repository with the user before posting.

## Issues and specs

- To publish a spec or ticket, create an issue with `gh issue create --title "..." --body-file -`. Pass the body through standard input.
- To fetch a ticket, run `gh issue view <n> --json number,title,body,author,createdAt,updatedAt,labels,comments,state`.
- List open issues with `gh issue list --state open --json number,title,labels,createdAt`. Add `--label <label>` to filter by [triage label](triage-labels.md).
- Change labels with `gh issue edit <n> --remove-label <old> --add-label <new>`.
- Comment with `gh issue comment <n> --body "..."`. When closing an issue, post the explanation first, then run `gh issue close <n>`. This preserves the comment even if someone already closed the issue.

## Sub-issues and blockers

For tickets from an existing spec, add `--parent <spec>` when creating each issue. To link an existing ticket, run `gh issue edit <spec> --add-sub-issue <ticket>`. If sub-issues are unavailable, start the ticket body with `Part of #<spec>`.

Create blockers first. Add `--blocked-by <n>,<n>` when creating a dependent ticket or use `gh issue edit <ticket> --add-blocked-by <blocker>`. Count open blockers with `gh api repos/plausible/ch/issues/<n> --jq .issue_dependencies_summary.blocked_by`. A ticket is unblocked when the count reaches zero. If dependencies are unavailable, record `Blocked by: #<n>, #<n>` at the top of the ticket and check each issue's state.

## Pull requests as a triage surface

**PRs as a request surface: no.**

For an ambiguous number, try `gh pr view <n>` first, then `gh issue view <n>`. If the flag changes to `yes`, apply the same triage labels and states to external contributions. Read the body with `gh pr view <n>`, comments with `gh pr view <n> --comments`, and changes with `gh pr diff <n>`. Use `gh pr comment`, `gh pr edit`, and `gh pr close` to update them.

List external contributions with this command.

```sh
gh api --paginate 'repos/plausible/ch/pulls?state=open' --jq '.[] | select(.author_association | IN("OWNER","MEMBER","COLLABORATOR") | not) | {number, title, author: .user.login, labels: [.labels[].name]}'
```

## Wayfinding operations

1. Before using `/wayfinder`, check that the required labels exist. Use one `wayfinder:map` issue for the destination, notes, decisions so far, and open questions. Link each ticket as a sub-issue and label it `wayfinder:research`, `wayfinder:prototype`, `wayfinder:grilling`, or `wayfinder:task`.
2. Choose the first open, unassigned ticket with no open blockers in map order. Replace `<map>` with the map issue number.

   ```sh
   gh api --paginate 'repos/plausible/ch/issues/<map>/sub_issues' --jq '.[] | select(.state == "open" and (.assignees | length) == 0 and .issue_dependencies_summary.blocked_by == 0) | "#\(.number) \(.title)"'
   ```

   If sub-issues are unavailable, keep a task list in the map body and apply the same checks to each linked ticket.
3. Claim the ticket with `gh issue edit <n> --add-assignee @me` before making any other changes.
4. Post the answer as a comment, close the ticket, then add a summary and link under `## Decisions so far` in the map.
