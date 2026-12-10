// These hosts belong to Vue Teleports; markdown updates own only their siblings.
export const videoMounts = new WeakSet<Node>()

const normalizeName = (text: string) => text.normalize('NFKC').toLowerCase().replace(/\s+/gu, '')

export function locateVideoMentions(body: HTMLElement, names: readonly string[]): (HTMLElement | undefined)[] {
  const selector = 'li,p,td,th,h1,h2,h3,h4,h5,h6'
  const blocks = Array.from(body.querySelectorAll<HTMLElement>(selector)).filter(el =>
    !el.closest('pre,code,[data-inline-video-mount]'))
  // Exclude nested blocks and our own player labels from a block's matching text.
  function directText(el: Element): string {
    return Array.from(el.childNodes, node => {
      if (node.nodeType === Node.TEXT_NODE) return node.textContent || ''
      if (!(node instanceof Element) || videoMounts.has(node) || node.matches(selector + ',pre,code')) return ''
      return directText(node)
    }).join('')
  }
  const indices = locateVideoMentionIndices(blocks.map(directText), names)
  return indices.map(index => index === undefined ? undefined : blocks[index])
}

export function locateVideoMentionIndices(labels: readonly string[], names: readonly string[]) {
  const normalized = names.map(normalizeName)
  // Keep whitespace in the prose so token boundaries survive display formatting.
  const text = labels.map(label => label.normalize('NFKC').toLowerCase())
  const positions = new Map<string, number>()
  const claimed = text.map(() => [] as {start: number; end: number}[])
  // Reserve every occurrence, including repeated or ambiguous long names.
  // Otherwise a shorter title could claim a suffix separated by a display space.
  const longestFirst = [...new Set(normalized.filter(Boolean))].sort((a, b) => b.length - a.length)
  for (const name of longestFirst) {
    const escaped = Array.from(name, char => char.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'))
    const pattern = new RegExp(String.raw`(?<![\p{L}\p{N}\p{M}_.+-])` + escaped.join(String.raw`\s*`) +
      String.raw`(?![\p{L}\p{N}\p{M}_.+-])`, 'gu')
    text.forEach((label, index) => {
      for (const match of label.matchAll(pattern)) {
        const start = match.index
        const end = start + match[0].length
        if (claimed[index].some(span => start < span.end && span.start < end)) continue
        claimed[index].push({start, end})
        if (!positions.has(name)) positions.set(name, index)
      }
    })
  }
  return normalized.map(name => normalized.indexOf(name) === normalized.lastIndexOf(name)
    ? positions.get(name) : undefined)
}
