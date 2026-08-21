import { useEffect, useState } from "react"
import Pea from "../Pea"
import PSHCollection from "../PSHCollection"


const useFresh = <Object extends Pea>(collection: PSHCollection, id?: string) => {
  const [data, setData] = useState<Object|undefined>()
  const [error, setError] = useState<Error|null>(null)

  useEffect(() => {
    setError(null)
    setData(undefined)
    if (id) {
      return collection.onDoc<Object>(id, setData, (error) => setError(error instanceof Error ? error : new Error(String(error))))
    }
  }, [collection, id])

  return { data, error }
}

export default useFresh