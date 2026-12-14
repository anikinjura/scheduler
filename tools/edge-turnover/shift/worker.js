importScripts("daily.js")
const pending = new Map()
// A duplicated tab can inherit sessionStorage. Use the actual sender tab instead.
chrome.runtime.onMessage.addListener((message, sender, reply) => {
  if (message !== "tab-key" || !Number.isInteger(sender.tab?.id)) return
  const key = "tab-" + sender.tab.id
  if (!pending.has(key)) pending.set(key, chrome.storage.session.get(key).then(async data => {
    if (data[key]) return data[key]
    const id = crypto.randomUUID()
    await chrome.storage.session.set({[key]:id})
    return id
  }).finally(() => pending.delete(key)))
  pending.get(key).then(reply, () => reply(null))
  return true
})
