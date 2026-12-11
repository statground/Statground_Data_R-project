const post = Reddit.newPostInSubreddit;
const subreddit = post.Subreddit.replace(/^r\//i, "").trim().toLowerCase();
const match = /^https?:\/\/(?:www\.)?reddit\.com\/r\/(rstats|rprogramming)\/comments\/([a-z0-9]+)(?:[/?#]|$)/i.exec(post.PostURL);
const timestamp = new Date(post.PostedAt);
const title = post.Title.trim();

if (!match || match[1].toLowerCase() !== subreddit || !title ||
    !/(?:Z|[+-]\d\d:\d\d)$/i.test(post.PostedAt) || !Number.isFinite(timestamp.getTime())) {
    Dropbox.createTextFileDb.skip("Missing or inconsistent Reddit post fields");
} else {
    const id = match[2].toLowerCase();
    Dropbox.createTextFileDb.setPath("webr-reddit");
    Dropbox.createTextFileDb.setFilename(subreddit + "-t3_" + id);
    Dropbox.createTextFileDb.setBody(JSON.stringify({
        schema: "webr.reddit.ifttt.v1",
        subreddit: subreddit,
        url: "https://www.reddit.com/r/" + subreddit + "/comments/" + id + "/",
        published_at: timestamp.toISOString(),
        title: title.slice(0, 500),
        content: post.Content.slice(0, 4000),
    }));
}
