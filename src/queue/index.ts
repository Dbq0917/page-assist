import { processKnowledge } from "@/libs/process-knowledge"
import { getResumableKnowledgeIds } from "@/db/dexie/knowledge-ledger"
import PubSub from "pubsub-js"

export const KNOWLEDGE_QUEUE = Symbol("queue")

const activeImports = new Set<string>()
const queuedImports = new Set<string>()
let queueTail: Promise<void> = Promise.resolve()

export const enqueueKnowledgeImport = (id: string) => {
  if (!id || queuedImports.has(id) || activeImports.has(id)) {
    return
  }

  queuedImports.add(id)
  queueTail = queueTail
    .then(async () => {
      queuedImports.delete(id)
      activeImports.add(id)
      try {
        await processKnowledge(null, id)
      } finally {
        activeImports.delete(id)
      }
    })
    .catch((error) => {
      queuedImports.delete(id)
      activeImports.delete(id)
      console.error(error)
    })
}

PubSub.subscribe(KNOWLEDGE_QUEUE, (_msg, id) => {
  enqueueKnowledgeImport(id)
})

export const resumeKnowledgeImports = async () => {
  const ids = await getResumableKnowledgeIds()
  for (const id of ids) {
    enqueueKnowledgeImport(id)
  }
}

window.addEventListener("beforeunload", (event) => {
  if (activeImports.size > 0) {
    event.preventDefault()
    event.returnValue = ""
  }
})
