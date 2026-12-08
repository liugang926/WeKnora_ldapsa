import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { parse } from '@vue/compiler-sfc'

function elementPaths(file, predicate) {
  const source = readFileSync(new URL(file, import.meta.url), 'utf8')
  const paths = []
  function visit(node, ancestors) {
    const path = [...ancestors, node]
    if (predicate(node)) paths.push(path)
    for (const child of node.children || []) visit(child, path)
  }
  visit(parse(source).descriptor.template.ast, [])
  return paths
}

function hasClass(node, name) {
  return node.props?.some(p => p.name === 'class' && p.value?.content.split(' ').includes(name))
}

test('both agent message variants supply video to the final answer body', () => {
  const paths = elementPaths('./botmsg.vue', n => n.tag === 'ChatVideoReplies')
  assert.equal(paths.length, 3)
  const slots = paths.filter(path => path.at(-2).props.some(p => p.name === 'slot' && p.arg?.content === 'answer-media'))
  assert.equal(slots.length, 2)
  assert.ok(slots.every(path => path.at(-3).tag === 'AgentStreamDisplay'))
  assert.ok(paths.some(path => hasClass(path.at(-2), 'content-wrapper')))

  const [slot] = elementPaths('./AgentStreamDisplay.vue',
    n => n.tag === 'slot' && n.props.some(p => p.name === 'name' && p.value?.content === 'answer-media'))
  assert.ok(hasClass(slot.at(-2), 'answer-content'))
  assert.ok(slot.at(-1).props.some(p => p.name === 'if' && p.exp?.content === 'event === pinnedAnswerEvent'))
  const children = slot.at(-3).children
  assert.ok(children.indexOf(slot.at(-2)) < children.findIndex(n => hasClass(n, 'answer-toolbar')))
})
