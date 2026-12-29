// Warns when an author has too many open pull requests.
//
// Review capacity is the bottleneck, so authors are expected to land or close
// existing work before opening more. Drafts are not counted and never warned
// about: they are not asking for review yet.
// This is advisory only — it never closes a pull request or fails the job.

import { appendFileSync } from "node:fs";

const MARKER = "<!-- pr-open-limit -->";
// GITHUB_TOKEN can only edit comments authored by the Actions bot itself.
const COMMENT_AUTHOR = "github-actions[bot]";
// Keep the comment readable for authors who are far over the limit.
const MAX_LISTED_PRS = 10;

function summary(text) {
  if (process.env.GITHUB_STEP_SUMMARY) {
    appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${text}\n`);
  }
  console.log(text);
}

function buildComment(author, total, limit, owner, repo, openPrs) {
  const listed = openPrs.slice(0, MAX_LISTED_PRS).map((pr) => {
    // Escape ASCII punctuation so titles stay literal Markdown link labels.
    const title = pr.title
      .replace(/\s+/g, " ")
      .replace(/[\x21-\x2f\x3a-\x40\x5b-\x60\x7b-\x7e]/g, "\\$&");
    // Redirect links avoid creating backlinks on the listed PRs.
    return `- [PR ${pr.number}: ${title}](https://redirect.github.com/${owner}/${repo}/pull/${pr.number})`;
  });
  const hidden = openPrs.length - listed.length;
  if (hidden > 0) {
    listed.push(`- ...and ${hidden} more`);
  }
  const list = listed.length > 0 ? `${listed.join("\n")}\n\n` : "";
  const query = `is:pr is:open author:${author} draft:false`;
  const url = `https://github.com/${owner}/${repo}/pulls?q=${encodeURIComponent(query)}`;

  return `${MARKER}
> [!WARNING]
> @${author} has **${total}** open non-draft pull requests in this repository, over the limit of **${limit}**.

Review is the scarcest resource here. Please land, close, or convert some of
these to draft before pushing this one forward.

${list}[View your open pull requests](${url})

This comment is advisory. A separate [CI limit](https://github.com/${owner}/${repo}/blob/main/.github/heavy-ci.md#admission-of-ready-prs) has its own threshold; above it, CI starts only for the author's oldest ready pull requests.`;
}

async function upsertComment(octokit, params, body) {
  const comments = await octokit.paginate(octokit.issues.listComments, {
    ...params,
    per_page: 100,
  });
  const existing = comments.find(
    (comment) =>
      comment.user?.login === COMMENT_AUTHOR && comment.body?.includes(MARKER)
  );

  if (existing) {
    await octokit.issues.updateComment({
      owner: params.owner,
      repo: params.repo,
      comment_id: existing.id,
      body,
    });
  } else {
    await octokit.issues.createComment({ ...params, body });
  }
}

(async () => {
  const { Octokit } = await import("@octokit/rest");

  const [owner, repo] = process.env.GITHUB_REPOSITORY.split("/");
  const prNumber = Number(process.env.PR_NUMBER);
  const author = process.env.PR_AUTHOR;
  const rawLimit = Number(process.env.MAX_OPEN_PRS);
  const limit = Number.isInteger(rawLimit) && rawLimit >= 0 ? rawLimit : 5;

  if (author.endsWith("[bot]")) {
    summary(`Skipping bot author \`${author}\`.`);
    return;
  }

  if (process.env.PR_IS_DRAFT === "true") {
    summary(`Skipping #${prNumber}: draft.`);
    return;
  }

  const octokit = new Octokit({ auth: process.env.GITHUB_TOKEN });

  const allOpen = await octokit.paginate(octokit.pulls.list, {
    owner,
    repo,
    state: "open",
    sort: "created",
    direction: "asc",
    per_page: 100,
  });
  // The pull request that triggered this run is already open, so exclude it and
  // report the total separately.
  const others = allOpen.filter(
    (pr) => pr.user?.login === author && pr.number !== prNumber && !pr.draft
  );
  const total = others.length + 1;

  if (others.length < limit) {
    summary(`\`${author}\` has ${total} open pull requests (limit ${limit}). OK.`);
    return;
  }

  summary(`\`${author}\` has ${total} open pull requests, over the limit of ${limit}.`);
  await upsertComment(
    octokit,
    { owner, repo, issue_number: prNumber },
    buildComment(author, total, limit, owner, repo, others)
  );
})().catch((error) => {
  console.error(error);
  process.exit(1);
});
