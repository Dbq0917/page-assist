import { getKnowledgeById } from "@/db/dexie/knowledge"
import {
  claimKnowledgeImport,
  commitKnowledgeChunk,
  createKnowledgeImportOwnerId,
  finishKnowledgeImport,
  getKnowledgeImportJob,
  KNOWLEDGE_IMPORT_BACKOFF_MS,
  KNOWLEDGE_IMPORT_CONCURRENCY,
  KNOWLEDGE_IMPORT_HEARTBEAT_MS,
  KNOWLEDGE_IMPORT_LEASE_MS,
  KNOWLEDGE_IMPORT_MAX_ATTEMPTS,
  recomputeKnowledgeStatus,
  recordKnowledgeChunkFailure,
  registerKnowledgeImportChunks,
  renewKnowledgeImportLease
} from "@/db/dexie/knowledge-ledger"
import { Source } from "@/db/dexie/types"
import { PageAssistPDFUrlLoader } from "@/loader/pdf-url"
import { getOllamaURL } from "@/services/ollama"
import { PageAssisCSVUrlLoader } from "@/loader/csv"
import { PageAssisTXTUrlLoader } from "@/loader/txt"
import { PageAssistDocxLoader } from "@/loader/docx"
import { cleanUrl } from "./clean-url"
import { sendEmbeddingCompleteNotification } from "./send-notification"
import { pageAssistEmbeddingModel } from "@/models/embedding"
import { getPageAssistTextSplitter } from "@/utils/text-splitter"
import { createSourceFingerprint } from "@/utils/source-fingerprint"
import { toArrayBufferFromBase64 } from "@/utils/to-source"
import { Document } from "@langchain/core/documents"

const sleep = (ms: number) =>
  new Promise<void>((resolve) => setTimeout(resolve, ms))

const loadSourceDocuments = async (source: Source): Promise<Document[]> => {
  if (source.type === "pdf" || source.type === "application/pdf") {
    return new PageAssistPDFUrlLoader({
      name: source.filename,
      url: source.content
    }).load()
  }

  if (source.type === "csv" || source.type === "text/csv") {
    return new PageAssisCSVUrlLoader({
      name: source.filename,
      url: source.content,
      options: {}
    }).load()
  }

  if (
    source.type === "docx" ||
    source.type ===
      "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
  ) {
    return new PageAssistDocxLoader({
      fileName: source.filename,
      buffer: await toArrayBufferFromBase64(source.content)
    }).load()
  }

  return new PageAssisTXTUrlLoader({
    name: source.filename,
    url: source.content
  }).load()
}

const mapWithConcurrency = async <T>(
  items: T[],
  concurrency: number,
  worker: (item: T) => Promise<void>
): Promise<void> => {
  if (items.length === 0) {
    return
  }

  let nextIndex = 0
  const workers = Array.from(
    { length: Math.min(concurrency, items.length) },
    async () => {
      while (true) {
        const index = nextIndex++
        if (index >= items.length) {
          return
        }
        await worker(items[index])
      }
    }
  )

  await Promise.all(workers)
}

const waitForImportAvailability = async (
  knowledgeId: string,
  sourceId: string
): Promise<"retry" | "completed" | "failed" | "missing" | "follower"> => {
  const deadline = Date.now() + KNOWLEDGE_IMPORT_LEASE_MS + 5_000

  while (Date.now() < deadline) {
    const job = await getKnowledgeImportJob(knowledgeId, sourceId)
    if (!job) {
      return "missing"
    }
    if (job.status === "completed") {
      return "completed"
    }
    if (job.status === "failed") {
      return "failed"
    }

    const ownerIsAlive =
      job.owner_id !== null &&
      Date.now() - job.owner_heartbeat < KNOWLEDGE_IMPORT_LEASE_MS
    if (!ownerIsAlive) {
      return "retry"
    }

    await sleep(1_000)
  }

  return "follower"
}

const embedChunkWithRetry = async ({
  knowledgeId,
  sourceId,
  ownerId,
  batchId,
  chunk,
  content,
  contentHash,
  metadata,
  embeddings,
  isOwnerLost
}: {
  knowledgeId: string
  sourceId: string
  ownerId: string
  batchId: string
  chunk: {
    id: string
    seq: number
    attempts: number
    status: string
  }
  content: string
  contentHash: string
  metadata: Record<string, any>
  embeddings: any
  isOwnerLost: () => boolean
}): Promise<void> => {
  let attempts = chunk.attempts

  while (attempts < KNOWLEDGE_IMPORT_MAX_ATTEMPTS) {
    if (isOwnerLost()) {
      return
    }

    try {
      const [embedding] = await embeddings.embedDocuments([content])
      if (!embedding) {
        throw new Error("Embedding model returned an empty result")
      }

      await commitKnowledgeChunk({
        knowledgeId,
        sourceId,
        ownerId,
        batchId,
        chunkId: chunk.id,
        content,
        contentHash,
        embedding,
        metadata
      })
      return
    } catch (error) {
      const failure = await recordKnowledgeChunkFailure({
        knowledgeId,
        sourceId,
        ownerId,
        batchId,
        chunkId: chunk.id,
        error
      })

      if (failure.state === "stale-owner") {
        return
      }

      attempts = failure.attempts
      if (failure.state === "exhausted" || isOwnerLost()) {
        return
      }

      const backoff =
        KNOWLEDGE_IMPORT_BACKOFF_MS * 2 ** (attempts - 1) +
        Math.floor(Math.random() * KNOWLEDGE_IMPORT_BACKOFF_MS)
      await sleep(backoff)
    }
  }
}

const processSource = async ({
  knowledgeId,
  embeddings,
  embeddingModelName,
  source,
  ownerId
}: {
  knowledgeId: string
  embeddings: any
  embeddingModelName: string
  source: Source
  ownerId: string
}): Promise<
  "owner" | "follower" | "completed" | "failed" | "missing" | "processing"
> => {
  if (!source.content) {
    return "missing"
  }

  const fingerprint = await createSourceFingerprint(source.content)
  let claim = await claimKnowledgeImport({
    knowledgeId,
    sourceId: source.source_id,
    ownerId,
    fingerprint,
    embeddingModel: embeddingModelName
  })

  if (claim.state === "follower") {
    const availability = await waitForImportAvailability(
      knowledgeId,
      source.source_id
    )
    if (availability !== "retry") {
      return availability
    }
    claim = await claimKnowledgeImport({
      knowledgeId,
      sourceId: source.source_id,
      ownerId,
      fingerprint,
      embeddingModel: embeddingModelName
    })
  }

  if (claim.state !== "owner") {
    return claim.state
  }

  await recomputeKnowledgeStatus(knowledgeId)

  const job = claim.job
  const batchId = job.batch_id
  let ownerLost = false
  const heartbeat = setInterval(async () => {
    const renewed = await renewKnowledgeImportLease({
      knowledgeId,
      sourceId: source.source_id,
      ownerId,
      batchId
    }).catch(() => false)

    if (!renewed) {
      ownerLost = true
      clearInterval(heartbeat)
    }
  }, KNOWLEDGE_IMPORT_HEARTBEAT_MS)

  try {
    const documents = await loadSourceDocuments(source)
    const textSplitter = await getPageAssistTextSplitter()
    const chunks = await textSplitter.splitDocuments(documents)
    const chunkHashes = await Promise.all(
      chunks.map((chunk) => createSourceFingerprint(chunk.pageContent))
    )
    const ledgerChunks = await registerKnowledgeImportChunks({
      knowledgeId,
      sourceId: source.source_id,
      ownerId,
      batchId,
      chunks: chunks.map((_, seq) => ({
        seq,
        content_hash: chunkHashes[seq]
      }))
    })

    if (ledgerChunks === "stale-owner") {
      return "follower"
    }

    const pendingChunks = ledgerChunks.filter(
      (chunk) =>
        chunk.status !== "written" &&
        !(
          chunk.status === "failed" &&
          chunk.attempts >= KNOWLEDGE_IMPORT_MAX_ATTEMPTS
        )
    )

    await mapWithConcurrency(
      pendingChunks,
      KNOWLEDGE_IMPORT_CONCURRENCY,
      async (chunk) => {
        await embedChunkWithRetry({
          knowledgeId,
          sourceId: source.source_id,
          ownerId,
          batchId,
          chunk,
          content: chunks[chunk.seq].pageContent,
          contentHash: chunk.content_hash,
          metadata: {
            ...chunks[chunk.seq].metadata,
            source: source.filename,
            type: source.type
          },
          embeddings,
          isOwnerLost: () => ownerLost
        })
      }
    )

    const result = await finishKnowledgeImport({
      knowledgeId,
      sourceId: source.source_id,
      ownerId,
      batchId
    })
    return result === "stale-owner" ? "follower" : result
  } catch (error) {
    console.error(
      `Error processing source ${source.source_id} in knowledge ${knowledgeId}`,
      error
    )
    const result = await finishKnowledgeImport({
      knowledgeId,
      sourceId: source.source_id,
      ownerId,
      batchId,
      error
    })
    return result === "stale-owner" ? "follower" : result
  } finally {
    clearInterval(heartbeat)
  }
}

export const processKnowledge = async (
  _msg: any,
  id: string,
  providedOwnerId?: string
): Promise<void> => {
  console.log(`Processing knowledge with id: ${id}`)
  const ownerId = providedOwnerId || createKnowledgeImportOwnerId()

  try {
    const knowledge = await getKnowledgeById(id)
    const ollamaUrl = await getOllamaURL()

    if (!knowledge) {
      console.error(`Knowledge with id ${id} not found`)
      return
    }

    const embeddings = await pageAssistEmbeddingModel({
      baseUrl: cleanUrl(ollamaUrl),
      model: knowledge.embedding_model
    })

    for (const source of knowledge.source || []) {
      await processSource({
        knowledgeId: knowledge.id,
        embeddings,
        embeddingModelName: knowledge.embedding_model,
        source,
        ownerId
      })
    }

    const status = await recomputeKnowledgeStatus(id)
    if (status === "finished") {
      await sendEmbeddingCompleteNotification()
    }
  } catch (error) {
    console.error(`Error processing knowledge with id ${id}`, error)
  } finally {
    console.log(`Finished processing knowledge with id ${id}`)
  }
}
