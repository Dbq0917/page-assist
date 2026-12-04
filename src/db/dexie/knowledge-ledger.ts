import { db } from "./schema"
import {
  Knowledge,
  KnowledgeChunk,
  KnowledgeImportJob,
  Source,
  VectorData
} from "./types"

export const KNOWLEDGE_IMPORT_LEASE_MS = 15_000
export const KNOWLEDGE_IMPORT_HEARTBEAT_MS = 5_000
export const KNOWLEDGE_IMPORT_MAX_ATTEMPTS = 4
export const KNOWLEDGE_IMPORT_CONCURRENCY = 2
export const KNOWLEDGE_IMPORT_BACKOFF_MS = 750

type ChunkDescriptor = {
  seq: number
  content_hash: string
}

export type KnowledgeImportClaim =
  | { state: "owner"; job: KnowledgeImportJob }
  | { state: "follower"; job: KnowledgeImportJob }
  | { state: "completed"; job: KnowledgeImportJob }
  | { state: "failed"; job: KnowledgeImportJob }
  | { state: "missing" }

export const knowledgeImportJobId = (knowledgeId: string, sourceId: string) =>
  `${knowledgeId}:${sourceId}`

export const knowledgeChunkId = (
  knowledgeId: string,
  sourceId: string,
  seq: number
) => `${knowledgeId}:${sourceId}:${seq}`

const jobIdFor = knowledgeImportJobId
const chunkIdFor = knowledgeChunkId

export const createKnowledgeImportOwnerId = () => {
  const randomPart =
    globalThis.crypto?.randomUUID?.() ||
    `${Math.random().toString(16).slice(2)}-${Date.now()}`
  return `knowledge-import-${randomPart}`
}

const vectorIdFor = (knowledgeId: string) => `vector:${knowledgeId}`

const removeSourceVectors = async (
  knowledgeId: string,
  sourceId: string
): Promise<void> => {
  const vectorData = await db.vectors.get(vectorIdFor(knowledgeId))
  if (!vectorData) {
    return
  }

  const remainingVectors = vectorData.vectors.filter(
    (vector) => vector.file_id !== sourceId
  )

  if (remainingVectors.length === vectorData.vectors.length) {
    return
  }

  if (remainingVectors.length === 0) {
    await db.vectors.delete(vectorIdFor(knowledgeId))
    return
  }

  await db.vectors.put({
    ...vectorData,
    vectors: remainingVectors
  })
}

const deleteSourceChunks = async (
  knowledgeId: string,
  sourceId: string
): Promise<void> => {
  await db.knowledgeChunks
    .where({ knowledge_id: knowledgeId, source_id: sourceId })
    .delete()
}

const countChunks = (chunks: KnowledgeChunk[]) => ({
  total: chunks.length,
  completed: chunks.filter((chunk) => chunk.status === "written").length,
  failed: chunks.filter(
    (chunk) =>
      chunk.status === "failed" &&
      chunk.attempts >= KNOWLEDGE_IMPORT_MAX_ATTEMPTS
  ).length
})

const updateJobCounts = (
  job: KnowledgeImportJob,
  chunks: KnowledgeChunk[]
): KnowledgeImportJob => {
  const counts = countChunks(chunks)
  return {
    ...job,
    total_chunks: counts.total,
    completed_chunks: counts.completed,
    failed_chunks: counts.failed,
    updated_at: Date.now()
  }
}

const getActiveSource = (
  knowledge: Knowledge | undefined,
  sourceId: string
) => {
  return knowledge?.source?.find((source) => source.source_id === sourceId)
}

const computeKnowledgeStatus = (
  knowledge: Knowledge,
  jobs: KnowledgeImportJob[]
): string => {
  if (knowledge.source.length === 0) {
    return "finished"
  }

  const jobsBySource = new Map(jobs.map((job) => [job.source_id, job] as const))

  if (jobs.some((job) => job.status === "failed")) {
    return "failed"
  }

  const allSourcesCompleted = knowledge.source.every(
    (source) => jobsBySource.get(source.source_id)?.status === "completed"
  )

  if (allSourcesCompleted) {
    return "finished"
  }

  if (jobs.length > 0) {
    return "processing"
  }

  return knowledge.status === "pending" ? "pending" : "processing"
}

const buildKnowledgeForStatus = (
  knowledge: Knowledge,
  status: string
): Knowledge => {
  if (status !== "finished") {
    return { ...knowledge, status }
  }

  return {
    ...knowledge,
    status,
    source: knowledge.source.map((source) => ({
      ...source,
      content: undefined
    }))
  }
}

export const recomputeKnowledgeStatus = async (
  knowledgeId: string
): Promise<string | undefined> => {
  return db.transaction("rw", db.knowledge, db.knowledgeImports, async () => {
    const knowledge = await db.knowledge.get(knowledgeId)
    if (!knowledge) {
      return undefined
    }

    const jobs = await db.knowledgeImports
      .where("knowledge_id")
      .equals(knowledgeId)
      .toArray()
    const status = computeKnowledgeStatus(knowledge, jobs)
    await db.knowledge.put(buildKnowledgeForStatus(knowledge, status))
    return status
  })
}

export const claimKnowledgeImport = async ({
  knowledgeId,
  sourceId,
  ownerId,
  fingerprint,
  embeddingModel
}: {
  knowledgeId: string
  sourceId: string
  ownerId: string
  fingerprint: string
  embeddingModel: string
}): Promise<KnowledgeImportClaim> => {
  return db.transaction(
    "rw",
    db.knowledge,
    db.knowledgeImports,
    db.knowledgeChunks,
    db.vectors,
    async () => {
      const knowledge = await db.knowledge.get(knowledgeId)
      const source = getActiveSource(knowledge, sourceId)

      if (!knowledge || !source) {
        return { state: "missing" }
      }

      const now = Date.now()
      const jobId = jobIdFor(knowledgeId, sourceId)
      let job = await db.knowledgeImports.get(jobId)
      let resetSource = false

      if (!job) {
        resetSource = true
      } else if (
        job.fingerprint !== fingerprint ||
        job.embedding_model !== embeddingModel
      ) {
        resetSource = true
      } else if (job.status === "completed") {
        if (source.fingerprint !== fingerprint) {
          await db.knowledge.put({
            ...knowledge,
            source: knowledge.source.map((item) =>
              item.source_id === sourceId ? { ...item, fingerprint } : item
            )
          })
        }
        return { state: "completed", job }
      } else if (job.status === "failed") {
        return { state: "failed", job }
      }

      if (resetSource) {
        await removeSourceVectors(knowledgeId, sourceId)
        await deleteSourceChunks(knowledgeId, sourceId)

        job = {
          id: jobId,
          knowledge_id: knowledgeId,
          source_id: sourceId,
          fingerprint,
          embedding_model: embeddingModel,
          batch_id: createKnowledgeImportOwnerId(),
          owner_id: ownerId,
          owner_heartbeat: now,
          status: "processing",
          total_chunks: 0,
          completed_chunks: 0,
          failed_chunks: 0,
          created_at: now,
          updated_at: now
        }
      } else {
        const ownerIsAlive =
          job.owner_id !== null &&
          now - job.owner_heartbeat < KNOWLEDGE_IMPORT_LEASE_MS

        if (job.owner_id !== ownerId && ownerIsAlive) {
          return { state: "follower", job }
        }

        const chunks = await db.knowledgeChunks
          .where({ knowledge_id: knowledgeId, source_id: sourceId })
          .toArray()
        const takeover = job.owner_id !== ownerId
        const nextBatchId = takeover
          ? createKnowledgeImportOwnerId()
          : job.batch_id
        let chunksForCounts = chunks

        if (takeover) {
          const updatedChunks = chunks.map((chunk) => {
            if (chunk.status === "written") {
              return chunk
            }

            const exhausted =
              chunk.status === "failed" &&
              chunk.attempts >= KNOWLEDGE_IMPORT_MAX_ATTEMPTS

            return {
              ...chunk,
              batch_id: nextBatchId,
              status: exhausted ? "failed" : "pending",
              updated_at: now
            } satisfies KnowledgeChunk
          })

          if (updatedChunks.length > 0) {
            await db.knowledgeChunks.bulkPut(updatedChunks)
          }
          chunksForCounts = updatedChunks
        }

        job = updateJobCounts(
          {
            ...job,
            owner_id: ownerId,
            owner_heartbeat: now,
            status: "processing",
            batch_id: nextBatchId,
            error: takeover ? undefined : job.error,
            updated_at: now
          },
          chunksForCounts
        )
      }

      if (source.fingerprint !== fingerprint) {
        await db.knowledge.put({
          ...knowledge,
          source: knowledge.source.map((item) =>
            item.source_id === sourceId ? { ...item, fingerprint } : item
          )
        })
      }

      await db.knowledgeImports.put(job)
      return { state: "owner", job }
    }
  )
}

export const registerKnowledgeImportChunks = async ({
  knowledgeId,
  sourceId,
  ownerId,
  batchId,
  chunks
}: {
  knowledgeId: string
  sourceId: string
  ownerId: string
  batchId: string
  chunks: ChunkDescriptor[]
}): Promise<KnowledgeChunk[] | "stale-owner"> => {
  return db.transaction(
    "rw",
    db.knowledgeImports,
    db.knowledgeChunks,
    db.vectors,
    async () => {
      const job = await db.knowledgeImports.get(jobIdFor(knowledgeId, sourceId))
      if (
        !job ||
        job.owner_id !== ownerId ||
        job.batch_id !== batchId ||
        job.status !== "processing"
      ) {
        return "stale-owner"
      }

      const descriptors = [...chunks]
        .sort((a, b) => a.seq - b.seq)
        .filter(
          (chunk, index, all) => index === 0 || chunk.seq !== all[index - 1].seq
        )

      let existing = await db.knowledgeChunks
        .where({ knowledge_id: knowledgeId, source_id: sourceId })
        .toArray()

      const needsReset =
        existing.length > 0 &&
        (existing.length !== descriptors.length ||
          descriptors.some((descriptor) => {
            const chunk = existing.find((item) => item.seq === descriptor.seq)
            return !chunk || chunk.content_hash !== descriptor.content_hash
          }))

      if (needsReset) {
        await removeSourceVectors(knowledgeId, sourceId)
        await deleteSourceChunks(knowledgeId, sourceId)
        existing = []
      }

      const existingIds = new Set(existing.map((chunk) => chunk.id))
      const now = Date.now()
      const newChunks: KnowledgeChunk[] = descriptors
        .filter(
          (descriptor) =>
            !existingIds.has(chunkIdFor(knowledgeId, sourceId, descriptor.seq))
        )
        .map((descriptor) => ({
          id: chunkIdFor(knowledgeId, sourceId, descriptor.seq),
          knowledge_id: knowledgeId,
          source_id: sourceId,
          seq: descriptor.seq,
          fingerprint: job.fingerprint,
          content_hash: descriptor.content_hash,
          batch_id: batchId,
          status: "pending",
          attempts: 0,
          updated_at: now
        }))

      if (newChunks.length > 0) {
        await db.knowledgeChunks.bulkAdd(newChunks)
      }

      const allChunks = await db.knowledgeChunks
        .where({ knowledge_id: knowledgeId, source_id: sourceId })
        .sortBy("seq")
      const updatedJob = updateJobCounts(job, allChunks)
      await db.knowledgeImports.put(updatedJob)
      return allChunks
    }
  )
}

export const commitKnowledgeChunk = async ({
  knowledgeId,
  sourceId,
  ownerId,
  batchId,
  chunkId,
  content,
  contentHash,
  embedding,
  metadata
}: {
  knowledgeId: string
  sourceId: string
  ownerId: string
  batchId: string
  chunkId: string
  content: string
  contentHash: string
  embedding: number[]
  metadata: Record<string, any>
}): Promise<"written" | "already-written" | "stale-owner" | "missing"> => {
  return db.transaction(
    "rw",
    db.knowledge,
    db.knowledgeImports,
    db.knowledgeChunks,
    db.vectors,
    async () => {
      const job = await db.knowledgeImports.get(jobIdFor(knowledgeId, sourceId))
      if (
        !job ||
        job.owner_id !== ownerId ||
        job.batch_id !== batchId ||
        job.status !== "processing"
      ) {
        return "stale-owner"
      }

      const knowledge = await db.knowledge.get(knowledgeId)
      const source = getActiveSource(knowledge, sourceId)
      if (!knowledge || !source) {
        return "missing"
      }

      if (source.fingerprint && source.fingerprint !== job.fingerprint) {
        return "stale-owner"
      }

      const chunk = await db.knowledgeChunks.get(chunkId)
      if (
        !chunk ||
        chunk.knowledge_id !== knowledgeId ||
        chunk.source_id !== sourceId ||
        chunk.content_hash !== contentHash
      ) {
        return "stale-owner"
      }

      if (chunk.status === "written") {
        return "already-written"
      }

      const vectorId = vectorIdFor(knowledgeId)
      const vectorData = await db.vectors.get(vectorId)
      const previousVectors = (vectorData?.vectors || []).filter(
        (vector) =>
          vector.chunk_id !== chunkId &&
          !(
            vector.file_id === sourceId &&
            vector.metadata?.source_id === sourceId &&
            vector.metadata?.seq === chunk.seq
          )
      )

      const nextVectorData: VectorData = {
        id: vectorId,
        vectors: [
          ...previousVectors,
          {
            file_id: sourceId,
            content,
            embedding,
            metadata: {
              ...metadata,
              source_id: sourceId,
              source_fingerprint: job.fingerprint,
              seq: chunk.seq,
              chunk_id: chunkId
            },
            chunk_id: chunkId,
            seq: chunk.seq,
            source_fingerprint: job.fingerprint
          }
        ]
      }

      await db.vectors.put(nextVectorData)
      await db.knowledgeChunks.put({
        ...chunk,
        status: "written",
        error: undefined,
        updated_at: Date.now()
      })

      const chunks = await db.knowledgeChunks
        .where({ knowledge_id: knowledgeId, source_id: sourceId })
        .toArray()
      await db.knowledgeImports.put(updateJobCounts(job, chunks))
      return "written"
    }
  )
}

export const recordKnowledgeChunkFailure = async ({
  knowledgeId,
  sourceId,
  ownerId,
  batchId,
  chunkId,
  error
}: {
  knowledgeId: string
  sourceId: string
  ownerId: string
  batchId: string
  chunkId: string
  error: unknown
}): Promise<
  | { state: "retry"; attempts: number }
  | { state: "exhausted"; attempts: number }
  | { state: "stale-owner" }
> => {
  return db.transaction(
    "rw",
    db.knowledgeImports,
    db.knowledgeChunks,
    async () => {
      const job = await db.knowledgeImports.get(jobIdFor(knowledgeId, sourceId))
      if (
        !job ||
        job.owner_id !== ownerId ||
        job.batch_id !== batchId ||
        job.status !== "processing"
      ) {
        return { state: "stale-owner" } as const
      }

      const chunk = await db.knowledgeChunks.get(chunkId)
      if (!chunk || chunk.status === "written") {
        return { state: "stale-owner" } as const
      }

      const attempts = chunk.attempts + 1
      const exhausted = attempts >= KNOWLEDGE_IMPORT_MAX_ATTEMPTS
      await db.knowledgeChunks.put({
        ...chunk,
        attempts,
        status: exhausted ? "failed" : "pending",
        error: error instanceof Error ? error.message : String(error),
        updated_at: Date.now()
      })

      const chunks = await db.knowledgeChunks
        .where({ knowledge_id: knowledgeId, source_id: sourceId })
        .toArray()
      await db.knowledgeImports.put(updateJobCounts(job, chunks))

      return {
        state: exhausted ? "exhausted" : "retry",
        attempts
      } as const
    }
  )
}

export const finishKnowledgeImport = async ({
  knowledgeId,
  sourceId,
  ownerId,
  batchId,
  error
}: {
  knowledgeId: string
  sourceId: string
  ownerId: string
  batchId: string
  error?: unknown
}): Promise<"completed" | "failed" | "processing" | "stale-owner"> => {
  const status = await db.transaction(
    "rw",
    db.knowledgeImports,
    db.knowledgeChunks,
    async () => {
      const job = await db.knowledgeImports.get(jobIdFor(knowledgeId, sourceId))
      if (
        !job ||
        job.owner_id !== ownerId ||
        job.batch_id !== batchId ||
        job.status !== "processing"
      ) {
        return "stale-owner" as const
      }

      const chunks = await db.knowledgeChunks
        .where({ knowledge_id: knowledgeId, source_id: sourceId })
        .toArray()
      const counts = countChunks(chunks)
      const hasExhausted = counts.failed > 0
      const allWritten = counts.total === counts.completed

      let nextStatus: KnowledgeImportJob["status"] = "processing"
      if (error || hasExhausted) {
        nextStatus = "failed"
      } else if (allWritten) {
        nextStatus = "completed"
      }

      await db.knowledgeImports.put({
        ...job,
        total_chunks: counts.total,
        completed_chunks: counts.completed,
        failed_chunks: counts.failed,
        status: nextStatus,
        error:
          error instanceof Error
            ? error.message
            : error
              ? String(error)
              : nextStatus === "failed"
                ? "Some chunks exhausted their retry budget"
                : undefined,
        updated_at: Date.now()
      })

      return nextStatus
    }
  )

  await recomputeKnowledgeStatus(knowledgeId)
  return status
}

export const renewKnowledgeImportLease = async ({
  knowledgeId,
  sourceId,
  ownerId,
  batchId
}: {
  knowledgeId: string
  sourceId: string
  ownerId: string
  batchId: string
}): Promise<boolean> => {
  return db.transaction("rw", db.knowledgeImports, async () => {
    const job = await db.knowledgeImports.get(jobIdFor(knowledgeId, sourceId))
    if (
      !job ||
      job.owner_id !== ownerId ||
      job.batch_id !== batchId ||
      job.status !== "processing"
    ) {
      return false
    }

    await db.knowledgeImports.put({
      ...job,
      owner_heartbeat: Date.now()
    })
    return true
  })
}

export const removeKnowledgeSource = async (
  knowledgeId: string,
  sourceId: string
): Promise<void> => {
  await db.transaction(
    "rw",
    db.knowledge,
    db.knowledgeImports,
    db.knowledgeChunks,
    db.vectors,
    async () => {
      const knowledge = await db.knowledge.get(knowledgeId)
      if (!knowledge) {
        return
      }

      const nextKnowledge = {
        ...knowledge,
        source: knowledge.source.filter(
          (source) => source.source_id !== sourceId
        )
      }
      const jobs = await db.knowledgeImports
        .where("knowledge_id")
        .equals(knowledgeId)
        .toArray()
      const nextJobs = jobs.filter((job) => job.source_id !== sourceId)

      await db.knowledgeImports.delete(jobIdFor(knowledgeId, sourceId))
      await deleteSourceChunks(knowledgeId, sourceId)
      await removeSourceVectors(knowledgeId, sourceId)

      const status = computeKnowledgeStatus(nextKnowledge, nextJobs)
      await db.knowledge.put(buildKnowledgeForStatus(nextKnowledge, status))
    }
  )
}

export const upsertKnowledgeSources = async (
  knowledgeId: string,
  incomingSources: Source[]
): Promise<void> => {
  await db.transaction(
    "rw",
    db.knowledge,
    db.knowledgeImports,
    db.knowledgeChunks,
    db.vectors,
    async () => {
      const knowledge = await db.knowledge.get(knowledgeId)
      if (!knowledge) {
        return
      }

      const nextSources = [...knowledge.source]
      const removedSourceIds = new Set<string>()
      const addedSources: Source[] = []

      for (const incomingSource of incomingSources) {
        const sameId = nextSources.find(
          (source) => source.source_id === incomingSource.source_id
        )
        const sameFilename = incomingSource.filename
          ? nextSources.find(
              (source) => source.filename === incomingSource.filename
            )
          : undefined
        const existingSource = sameId || sameFilename

        if (
          existingSource?.fingerprint &&
          existingSource.fingerprint === incomingSource.fingerprint
        ) {
          continue
        }

        if (existingSource) {
          const index = nextSources.findIndex(
            (source) => source.source_id === existingSource.source_id
          )
          if (index >= 0) {
            nextSources.splice(index, 1)
          }
          removedSourceIds.add(existingSource.source_id)
        }

        nextSources.push(incomingSource)
        addedSources.push(incomingSource)
      }

      for (const sourceId of removedSourceIds) {
        await db.knowledgeImports.delete(jobIdFor(knowledgeId, sourceId))
        await deleteSourceChunks(knowledgeId, sourceId)
        await removeSourceVectors(knowledgeId, sourceId)
      }

      const jobs = await db.knowledgeImports
        .where("knowledge_id")
        .equals(knowledgeId)
        .toArray()
      const status =
        addedSources.length > 0
          ? "processing"
          : computeKnowledgeStatus({ ...knowledge, source: nextSources }, jobs)

      await db.knowledge.put(
        buildKnowledgeForStatus({ ...knowledge, source: nextSources }, status)
      )
    }
  )
}

export const removeKnowledgeWithLedger = async (
  knowledgeId: string
): Promise<void> => {
  await db.transaction(
    "rw",
    db.knowledge,
    db.knowledgeImports,
    db.knowledgeChunks,
    db.vectors,
    async () => {
      await db.knowledge.delete(knowledgeId)
      await db.knowledgeImports
        .where("knowledge_id")
        .equals(knowledgeId)
        .delete()
      await db.knowledgeChunks
        .where("knowledge_id")
        .equals(knowledgeId)
        .delete()
      await db.vectors.delete(vectorIdFor(knowledgeId))
    }
  )
}

export const getKnowledgeImportJob = async (
  knowledgeId: string,
  sourceId: string
): Promise<KnowledgeImportJob | undefined> => {
  return db.knowledgeImports.get(jobIdFor(knowledgeId, sourceId))
}

export const getResumableKnowledgeIds = async (): Promise<string[]> => {
  const [jobs, processingKnowledge] = await Promise.all([
    db.knowledgeImports
      .where("status")
      .anyOf("pending", "processing")
      .toArray(),
    db.knowledge.where("status").equals("processing").toArray()
  ])

  return Array.from(
    new Set([
      ...jobs.map((job) => job.knowledge_id),
      ...processingKnowledge.map((knowledge) => knowledge.id)
    ])
  )
}
