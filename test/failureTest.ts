import { delay } from '../src/tools.ts'
import { expect } from 'vitest'
import * as helper from './testHelper.ts'
import { assertTruthy } from './testHelper.ts'
import { ctx } from './hooks.ts'
import * as plans from '../src/plans.ts'

describe('failure', function () {
  it('should reject missing id argument', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)
    await expect(async () => {
      // @ts-ignore
      await ctx.boss.fail()
    }).rejects.toThrow()
  })

  it('should fail a job when requested', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)

    await ctx.boss.send(ctx.schema)

    const [job] = await ctx.boss.fetch(ctx.schema)

    await ctx.boss.fail(ctx.schema, job.id)
  })

  it('should fail a batch of jobs', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)

    await Promise.all([
      ctx.boss.send(ctx.schema),
      ctx.boss.send(ctx.schema),
      ctx.boss.send(ctx.schema)
    ])

    const jobs = await ctx.boss.fetch(ctx.schema, { batchSize: 3 })

    const result = await ctx.boss.fail(ctx.schema, jobs.map(job => job.id))

    expect(result.jobs.length).toBe(3)
  })

  it('should fail a batch of jobs with a data arg', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)
    const message = 'some error'

    await Promise.all([
      ctx.boss.send(ctx.schema),
      ctx.boss.send(ctx.schema),
      ctx.boss.send(ctx.schema)
    ])

    const jobs = await ctx.boss.fetch(ctx.schema, { batchSize: 3 })

    await ctx.boss.fail(ctx.schema, jobs.map(job => job.id), new Error(message))

    const results = await Promise.all(jobs.map(job => ctx.boss!.getJobById(ctx.schema, job.id)))

    // @ts-ignore
    expect(results.every(i => i!.output.message === message)).toBeTruthy()
  })

  it('should preserve nested objects within a payload that is an instance of Error', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)

    const failPayload = new Error('Something went wrong')
    // @ts-ignore
    failPayload.some = { deeply: { nested: { reason: 'nuna' } } }

    const jobId = await ctx.boss.send(ctx.schema)

    expect(jobId).toBeTruthy()

    assertTruthy(jobId)
    await ctx.boss.fail(ctx.schema, jobId, failPayload)

    const job = await ctx.boss.getJobById(ctx.schema, jobId)

    expect(job?.output).toBeTruthy()

    // @ts-ignore
    expect(job.output.some.deeply.nested.reason).toBe(failPayload.some.deeply.nested.reason)
  })

  it('failure via Promise reject() should pass string wrapped in value prop', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig, __test__enableSpies: true })
    const failPayload = 'mah error'

    const spy = ctx.boss.getSpy(ctx.schema)
    const jobId = await ctx.boss.send(ctx.schema)

    expect(jobId).toBeTruthy()

    await ctx.boss.work(ctx.schema, () => Promise.reject(failPayload))

    assertTruthy(jobId)
    await spy.waitForJobWithId(jobId, 'failed')

    const job = await ctx.boss.getJobById(ctx.schema, jobId)

    assertTruthy(job)
    expect((job.output as { value: string }).value).toBe(failPayload)
  })

  it('failure via Promise reject() should pass object payload', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig, __test__enableSpies: true })
    const something = 'clever'

    const spy = ctx.boss.getSpy(ctx.schema)
    const errorResponse = new Error('custom error')
    // @ts-ignore
    errorResponse.something = something

    const jobId = await ctx.boss.send(ctx.schema)

    expect(jobId).toBeTruthy()

    await ctx.boss.work(ctx.schema, () => Promise.reject(errorResponse))

    assertTruthy(jobId)
    await spy.waitForJobWithId(jobId, 'failed')

    const job = await ctx.boss.getJobById(ctx.schema, jobId)

    assertTruthy(job)
    expect((job.output as { something: string }).something).toBe(something)
  })

  it('failure with Error object should be saved in the job', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig, __test__enableSpies: true })
    const message = 'a real error!'

    const spy = ctx.boss.getSpy(ctx.schema)
    const jobId = await ctx.boss.send(ctx.schema)

    expect(jobId).toBeTruthy()

    await ctx.boss.work(ctx.schema, async () => { throw new Error(message) })

    assertTruthy(jobId)
    await spy.waitForJobWithId(jobId, 'failed')

    const job = await ctx.boss.getJobById(ctx.schema, jobId)

    assertTruthy(job)
    expect((job.output as { message: string }).message.includes(message)).toBeTruthy()
  })

  it('should fail a job with custom connection', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)

    await ctx.boss.send(ctx.schema)

    const [job] = await ctx.boss.fetch(ctx.schema)

    let called = false
    const _db = await helper.getDb()
    const db = {
      // @ts-ignore
      async executeSql (sql, values) {
        called = true
        // @ts-ignore
        return _db.pool.query(sql, values)
      }
    }

    await ctx.boss.fail(ctx.schema, job.id, null, { db })

    expect(called).toBe(true)
  })

  it('failure with circular payload should be safely serialized', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig, __test__enableSpies: true })

    const spy = ctx.boss.getSpy(ctx.schema)
    const jobId = await ctx.boss.send(ctx.schema)

    expect(jobId).toBeTruthy()

    const message = 'mhmm'

    await ctx.boss.work(ctx.schema, { pollingIntervalSeconds: 0.5 }, async () => {
      const err = { message }
      // @ts-ignore
      err.myself = err
      throw err
    })

    assertTruthy(jobId)
    await spy.waitForJobWithId(jobId, 'failed')

    const job = await ctx.boss.getJobById(ctx.schema, jobId)

    assertTruthy(job)
    expect((job.output as { message: string }).message).toBe(message)
  })

  it('dead letter queues are working', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig, noDefault: true })

    const deadLetter = `${ctx.schema}_dlq`

    await ctx.boss.createQueue(deadLetter)
    await ctx.boss.createQueue(ctx.schema, { deadLetter })

    const jobId = await ctx.boss.send(ctx.schema, { key: ctx.schema }, { retryLimit: 0 })

    expect(jobId).toBeTruthy()

    await ctx.boss.fetch(ctx.schema)
    assertTruthy(jobId)
    await ctx.boss.fail(ctx.schema, jobId)

    const [job] = await ctx.boss.fetch<{ key: string }>(deadLetter)

    expect(job.data.key).toBe(ctx.schema)
  })

  it('should fail active jobs in a worker during shutdown', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)

    const jobId = await ctx.boss.send(ctx.schema, null, { retryLimit: 1 })

    await ctx.boss.work(ctx.schema, async () => await delay(4000))

    await delay(500)

    await ctx.boss.stop({ timeout: 2000 })

    await ctx.boss.start()

    const [job] = await ctx.boss.fetch(ctx.schema)

    expect(job?.id).toBe(jobId)
  })

  it('should change the job table only once per statement', function () {
    // CockroachDB rejects a statement that modifies the same table more than once
    const statements = [
      plans.failJobsById('s', 'job'),
      plans.failJobsByTimeout('s', 'job', ['q']),
      plans.failJobsByHeartbeat('s', 'job', ['q'])
    ]

    for (const sql of statements) {
      expect(sql.match(/INSERT INTO|DELETE FROM|UPDATE s\./g)).toEqual(['INSERT INTO'])
    }
  })

  it('should keep every other column of a job when it is retried', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)

    const jobId = await ctx.boss.send(ctx.schema, { a: 1 }, {
      priority: 3,
      retryLimit: 2,
      retryDelay: 1,
      retryBackoff: true,
      retryDelayMax: 7,
      singletonKey: 'key',
      singletonSeconds: 60,
      expireInSeconds: 77,
      heartbeatSeconds: 11,
      group: { id: 'g', tier: 't' }
    })
    assertTruthy(jobId)
    await ctx.boss.fetch(ctx.schema)

    const changed = ['state', 'start_after', 'output', 'heartbeat_on']
    const read = async () => {
      const { rows: [row] } = await helper.findJobs(ctx.schema, 'id = $1', [jobId])
      return row
    }
    const before = await read()

    await ctx.boss.fail(ctx.schema, jobId, { reason: 'x' })

    const after = await read()

    expect(after.state).toBe('retry')
    expect(after.output).toEqual({ reason: 'x' })
    expect(after.heartbeat_on).toBe(null)
    expect(after.completed_on).toBe(null)
    for (const column of changed) {
      delete before[column]
      delete after[column]
    }
    expect(after).toEqual(before)
  })

  it('should copy a job to the dead letter queue once, when no retries are left', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig, noDefault: true })

    const deadLetter = `${ctx.schema}_dlq`
    await ctx.boss.createQueue(deadLetter, { retryLimit: 7, retryDelay: 5, retryBackoff: true, deleteAfterSeconds: 123 })
    await ctx.boss.createQueue(ctx.schema, { deadLetter, retryLimit: 1 })

    const jobId = await ctx.boss.send(ctx.schema, { a: 1 })
    assertTruthy(jobId)

    await ctx.boss.fetch(ctx.schema)
    const first = await ctx.boss.fail(ctx.schema, jobId, { attempt: 1 })
    expect(first.affected).toBe(1)
    expect((await ctx.boss.getJobById(ctx.schema, jobId))?.state).toBe('retry')
    expect(await helper.countJobs(ctx.schema, 'job', 'name = $1', [deadLetter])).toBe(0)

    await ctx.boss.fetch(ctx.schema)
    const second = await ctx.boss.fail(ctx.schema, jobId, { attempt: 2 })
    expect(second.affected).toBe(1)

    const again = await ctx.boss.fail(ctx.schema, jobId, { attempt: 3 })
    expect(again.affected).toBe(0)

    const job = await ctx.boss.getJobById(ctx.schema, jobId)
    expect(job?.state).toBe('failed')
    expect(job?.completedOn).toBeTruthy()
    expect(job?.output).toEqual({ attempt: 2 })
    expect(job?.data).toEqual({ a: 1 })

    const { rows: copies } = await helper.findJobs(ctx.schema, 'name = $1', [deadLetter])
    expect(copies.length).toBe(1)
    expect(copies[0]).toMatchObject({
      state: 'created',
      data: { a: 1 },
      output: { attempt: 2 },
      priority: 0,
      retry_count: 0,
      retry_limit: 7,
      retry_delay: 5,
      retry_backoff: true,
      deletion_seconds: 123,
      started_on: null,
      completed_on: null,
      dead_letter: null
    })
  })

  it('should fail a batch with and without retries left', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig, noDefault: true })

    const deadLetter = `${ctx.schema}_dlq`
    await ctx.boss.createQueue(deadLetter)
    await ctx.boss.createQueue(ctx.schema, { deadLetter })

    const ids = await Promise.all([0, 1, 0, 1].map((retryLimit, i) => ctx.boss!.send(ctx.schema, { i }, { retryLimit })))
    await ctx.boss.fetch(ctx.schema, { batchSize: 4 })
    const { affected } = await ctx.boss.fail(ctx.schema, ids as string[])

    expect(affected).toBe(4)
    const states = await Promise.all(ids.map(async id => (await ctx.boss!.getJobById(ctx.schema, id!))?.state))
    expect(states).toEqual(['failed', 'retry', 'failed', 'retry'])

    const { rows: copies } = await helper.findJobs(ctx.schema, 'name = $1', [deadLetter])
    expect(copies.map((c: any) => c.data.i).sort()).toEqual([0, 2])
  })

  it('should retry every dead letter copy in a batch, although copies have no policy', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig, noDefault: true })

    const deadLetter = `${ctx.schema}_dlq`
    await ctx.boss.createQueue(deadLetter, { retryLimit: 2 })
    await ctx.boss.createQueue(ctx.schema, { deadLetter, retryLimit: 0 })

    const ids = await Promise.all([0, 1, 2].map(i => ctx.boss!.send(ctx.schema, { i })))
    await ctx.boss.fetch(ctx.schema, { batchSize: 3 })
    await ctx.boss.fail(ctx.schema, ids as string[])

    const copies = await ctx.boss.fetch(deadLetter, { batchSize: 3, includeMetadata: true })
    expect(copies.map(copy => copy.policy)).toEqual([null, null, null])

    const copyIds = copies.map(copy => copy.id)
    const { affected } = await ctx.boss.fail(deadLetter, copyIds)

    expect(affected).toBe(3)
    const states = await Promise.all(copyIds.map(async id => (await ctx.boss!.getJobById(deadLetter, id))?.state))
    expect(states).toEqual(['retry', 'retry', 'retry'])
  })

  it('should undo both the state and the dead letter copy when the transaction is rolled back', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig, noDefault: true })

    const deadLetter = `${ctx.schema}_dlq`
    await ctx.boss.createQueue(deadLetter)
    await ctx.boss.createQueue(ctx.schema, { deadLetter, retryLimit: 0 })
    const jobId = await ctx.boss.send(ctx.schema)
    assertTruthy(jobId)
    await ctx.boss.fetch(ctx.schema)

    const _db = await helper.getDb()
    // @ts-ignore
    const client = await _db.pool.connect()
    try {
      await client.query('BEGIN')
      const { affected } = await ctx.boss.fail(ctx.schema, jobId, null, {
        db: { executeSql: (sql: string, values?: unknown[]) => client.query(sql, values) }
      })
      expect(affected).toBe(1)
      await client.query('ROLLBACK')
    } finally {
      client.release()
      await _db.close()
    }

    expect((await ctx.boss.getJobById(ctx.schema, jobId))?.state).toBe('active')
    expect(await helper.countJobs(ctx.schema, 'job', 'name = $1', [deadLetter])).toBe(0)
  })

  it('should copy expired jobs once when several instances expire them at the same time', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig, noDefault: true })

    const deadLetter = `${ctx.schema}_dlq`
    await ctx.boss.createQueue(deadLetter)
    await ctx.boss.createQueue(ctx.schema, { deadLetter, retryLimit: 0, expireInSeconds: 1 })
    await ctx.boss.insert(ctx.schema, Array.from({ length: 20 }, (_, i) => ({ data: { i } })))
    await ctx.boss.fetch(ctx.schema, { batchSize: 20 })
    await delay(1500)

    const sql = plans.failJobsByTimeout(ctx.schema, 'job', [ctx.schema])
    const dbs = await Promise.all(Array.from({ length: 4 }, () => helper.getDb()))
    // an instance may lose the race with a serialization error, it tries again on its next interval
    const results = await Promise.allSettled(dbs.map(db => db.executeSql(sql)))
    await Promise.all(dbs.map(db => db.close()))

    expect(results.some(r => r.status === 'fulfilled')).toBe(true)
    expect(await helper.countJobs(ctx.schema, 'job', 'name = $1 AND state = \'failed\'', [ctx.schema])).toBe(20)
    const { rows: copies } = await helper.findJobs(ctx.schema, 'name = $1', [deadLetter])
    expect(new Set(copies.map((c: any) => c.data.i)).size).toBe(20)
    expect(copies.length).toBe(20)
  })
})
