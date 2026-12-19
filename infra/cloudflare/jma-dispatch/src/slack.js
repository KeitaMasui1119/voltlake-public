// Posts a plain-text message to the #voltlake-alerts Incoming Webhook.
//
// The webhook URL is a Worker secret (`wrangler secret put SLACK_WEBHOOK_URL`),
// never a `vars` entry: anyone holding it can post to the channel. It is the
// same URL as the repository secret notify-failure.yml uses.

// Slack answers 200 "ok"; its error bodies are short ("invalid_payload").
const MAX_ERROR_BODY_CHARS = 200;

/** Escape the three characters Slack's mrkdwn treats as control characters. */
export function escapeSlack(text) {
  return String(text)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;");
}

/**
 * Post `text` to Slack.
 *
 * Without the secret it logs and returns false instead of throwing: a Worker
 * deployed before the secret is set must keep dispatching and scraping. A
 * failed post throws, naming the status but never the URL (the URL is the
 * credential).
 *
 * @param {{SLACK_WEBHOOK_URL?: string}} env
 * @param {string} text already escaped where it carries outside text
 * @param {typeof fetch} [fetchImpl] replaced in tests
 * @returns {Promise<boolean>} whether a message was sent
 */
export async function postToSlack(env, text, fetchImpl = fetch) {
  if (!env.SLACK_WEBHOOK_URL) {
    console.warn(
      "SLACK_WEBHOOK_URL is not set; run `wrangler secret put SLACK_WEBHOOK_URL`. Not sent: " +
        text,
    );
    return false;
  }
  const response = await fetchImpl(env.SLACK_WEBHOOK_URL, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ text }),
  });
  if (!response.ok) {
    const body = (await response.text()).slice(0, MAX_ERROR_BODY_CHARS);
    throw new Error(`Slack webhook answered HTTP ${response.status} ${body}`);
  }
  return true;
}
