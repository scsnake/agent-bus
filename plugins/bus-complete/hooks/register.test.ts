import { expect, test } from 'claude-code/testing'

const ROWS = [
  { address: 'cthgpu/@phd-lead', description: 'agy · orchestrator · busy' },
  { address: 'cthgpu/@phd-opus-1', description: 'claude · worker · idle' },
]
type Rows = { suggestions: readonly { text: string; description?: string }[] }
type Raise = { prompt: { autocomplete: (input: object) => Promise<Rows> } }

const ran = (exitCode: number, stdout: string) => ({
  value: { exitCode, stdout, stderr: '', isStdoutTruncated: false, isStderrTruncated: false },
})
// The kit raises every event, but its types leave this one out (2.1.355).
const type = ($: unknown, token: string) =>
  ($ as Raise).prompt.autocomplete({ text: `ask ${token}`, cursor: 4 + token.length, token, start: 4 })

test('a $ token lists the sessions and writes the real address', async ($, on) => {
  const calls: (readonly string[])[] = []
  on('prompt.autocomplete', () => ({ suggestions: [{ text: 'other' }] }))
  on('process.run', (_, e) => {
    calls.push(e.argv)
    return ran(0, JSON.stringify(ROWS))
  })
  const { suggestions } = await type($, '$cthgpu/phd-')
  expect(calls).toEqual([['bus', 'complete', '$cthgpu/phd-', '--json']])
  expect(suggestions.map(s => s.text)).toEqual(['other', 'cthgpu/@phd-lead', 'cthgpu/@phd-opus-1'])
  expect(suggestions[2]?.description).toBe('claude · worker · idle')
})

test('other tokens never start bus', async ($, on) => {
  let count = 0
  on('prompt.autocomplete', () => ({ suggestions: [] }))
  on('process.run', () => {
    count += 1
    return ran(0, '[]')
  })
  for (const token of ['$HOME', '@src/a.ts', '/bus', 'phd-', '$(id)', '$a;b']) {
    expect((await type($, token)).suggestions).toEqual([])
  }
  expect(count).toBe(0)
})

test('a failing, missing or wrong bus adds no rows', async ($, on) => {
  const answers = [
    () => ran(2, 'invalid choice') /* an old bus */,
    () => ran(0, 'not json'),
    () => ran(0, '{"a":1}'),
    () => {
      throw new Error('ENOENT')
    },
  ]
  let n = 0
  on('prompt.autocomplete', () => ({ suggestions: [{ text: 'other' }] }))
  on('process.run', () => answers[n++]!())
  for (const _ of answers) {
    expect((await type($, '$phd')).suggestions.map(s => s.text)).toEqual(['other'])
  }
  expect(n).toBe(answers.length)
})
