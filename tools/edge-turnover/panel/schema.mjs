const money = new Set((
  "price priceInCurrency estimatedPrice estimatedValue amount cost totalPrice paymentAmount " +
  "totalAmount unitPrice declaredValue declaredPrice totalCost discount discountedPrice balance " +
  "refundAmount returnAmount paidAmount priceBeforeDiscount priceAfterDiscount itemPrice " +
  "totalPriceInCurrency priceInKopecks amountInCurrency estimatedCost compensationAmount"
).split(" "))

// Count each named field at most once per response, even across nested arrays.
export function monetaryFields(paths = []) {
  const names = paths.map(path => path.split(" ")[0].split(".").pop())
  return [...new Set(names.filter(name => money.has(name)))].sort()
}

// Only fixed labels may leave the analyser, including for dynamic object keys.
const fields = new Set((
  "originalPostingId originalPostingNumber originalOrderId originalExemplarId returnPostingId " +
  "returnReasonId returnStatus returnItems returnRequestId refusalReasonId rejectedItems " +
  "giveoutId giveoutStatus givenOutAt isRefused isRefunded isReturnedToSeller acceptedAt " +
  "product skuInfo vendorId pricesInfo money units nanos " +
  "logV2 totalCount exemplarName productName skuId offerId sellerId articleType statusGroup " +
  "paymentType paymentStatus totalAmount unitPrice declaredValue declaredPrice totalCost " +
  "discount discountedPrice currency value balance refundAmount returnId returnNumber " +
  "isIssued isGivenOut isCancelled isAccepted isPartial returnedAt issuedAt operationId " +
  "data result payload entries items products goods orders order postings posting " +
  "article articles contents exemplars exemplar giveout giveOut returns prices priceInfo " +
  "orderId orderNumber postingId postingNumber exemplarId id sku productId articleId " +
  "price priceInCurrency estimatedPrice estimatedValue amount cost totalPrice paymentAmount " +
  "currencyCode isReturned isRejected status statusName operationType moment quantity exemplarCount"
).split(" "))

for (const name of money) fields.add(name)

export function category(raw) {
  const url = new URL(raw)
  if (url.origin !== "https://turbo-pvz.ozon.ru" || !url.pathname.startsWith("/api2/")) return
  const path = url.pathname.toLowerCase()
  if (/returns?[-_]?from[-_]?customer|customer[-_]?returns?/.test(path)) return "возврат от покупателя"
  if (/reject|refus|decline/.test(path)) return "отказ"
  if (/return|refund/.test(path)) return "возврат (тип не уточнён)"
  if (/give[-_]?out|hand[-_]?out|issuance/.test(path)) return "выдача"
  if (/posting|article|exemplar|order/.test(path)) return "отправление или заказ"
}

export function schema(value) {
  const paths = new Set()
  let budget = 5000
  function visit(item, path, depth) {
    if (--budget < 0 || depth > 16) throw Error("limit")
    const type = item === null ? "null" : Array.isArray(item) ? "array" : typeof item
    if (path !== "$" && !path.endsWith(".*")) paths.add(path + " " + type)
    if (type === "array") {
      for (const child of item) visit(child, path + "[]", depth + 1)
    } else if (type === "object") {
      for (const key of Object.keys(item)) {
        if (/customer|recipient|phone|address|passport|token|password|cookie|login|user|client|contact|auth/i.test(key)) continue
        visit(item[key], path + "." + (fields.has(key) ? key : "*"), depth + 1)
      }
    }
  }
  visit(value, "$", 0)
  return [...paths].sort()
}

// Never emit request paths, dynamic segments, headers or query strings.
export function source(raw) {
  const path = new URL(raw).pathname.toLowerCase()
  if (path === "/api2/reports/give_out/logv2") return "give_out/logV2"
  if (path === "/api2/article-tracking/entity/full-info") return "Entity/full-info"
  const parts = path.match(/returns?[-_]?from[-_]?customer|customer[-_]?returns?|give[-_]?out|hand[-_]?out|issuance|return|refund|reject|refusal|refuse|decline|posting|article|exemplar|order|confirm|complete|cancel|validate|scan|search|check|list|detail|info|create|accept|prepare|preview|calculate|reason|barcode|product|item|price|status|available|history|resolve|process|init|submit|finish|get|find|start/g)
  return parts?.slice(0, 8).join("/") || "other"
}
