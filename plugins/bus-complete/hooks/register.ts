import type { Register } from 'claude-code'

type Row = { address: string; description: string }

// `$cthgpu/phd-`: `bus complete` finds the sessions. Taking a row writes the real address, for example
// `cthgpu/@phd-opus-1`, so nothing has to decode `$` later. $HOME and $PATH ask nothing: names are lowercase.
const TOKEN = /^\$[a-z0-9@/_-]*$/

const parse = (stdout: string): Row[] => {
  const rows: unknown = JSON.parse(stdout)
  return Array.isArray(rows) ? rows.filter(r => typeof r?.address === 'string' && r.address !== '') : []
}

export const register: Register = on => {
  on('prompt.autocomplete', { token: TOKEN }, async ($, e, next) => {
    const below = await next(e)
    try {
      const ran = await $.process.run(['bus', 'complete', e.token, '--json'], { timeoutMs: 3000 })
      if (ran.exitCode !== 0) return below
      const mine = parse(ran.stdout).map(r => ({
        text: r.address,
        label: r.address,
        description: String(r.description ?? ''),
      }))
      return { suggestions: [...below.suggestions, ...mine] }
    } catch {
      return below // no `bus` on PATH, or it is too slow: the prompt works as before
    }
  })
}
