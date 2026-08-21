import { sleep } from '../src/util'

describe('sleep', () => {
  it('resolves after roughly the given delay', async () => {
    const start = Date.now()
    await sleep(10)
    expect(Date.now() - start).toBeGreaterThanOrEqual(5)
  })
})
