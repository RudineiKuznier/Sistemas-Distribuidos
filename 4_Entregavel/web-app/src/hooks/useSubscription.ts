import { useEffect, useRef } from 'react'
import { wsClient } from '@/lib/graphqlWs'

export function useSubscription<T>(
  query: string,
  variables: Record<string, unknown> | null,
  onData: (data: T) => void,
) {
  const onDataRef = useRef(onData)
  useEffect(() => {
    onDataRef.current = onData
  }, [onData])

  const key = JSON.stringify(variables)

  useEffect(() => {
    if (!variables) return
    return wsClient.subscribe<T>(
      { query, variables },
      {
        next: (msg) => {
          if (msg.errors?.length) console.error(msg.errors[0].message)
          else if (msg.data) onDataRef.current(msg.data)
        },
        error: (e) => console.error('Subscription error', e),
        complete: () => {},
      },
    )
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [query, key])
}