import { useEffect, useState } from 'react'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardHeader, CardTitle } from '@/components/ui/card'
import { DialogEmail } from '@/components/pages/DialogEmail'
import { useSubscription } from '@/hooks/useSubscription'

const CANCEL_ORDER = `
  mutation CancelOrder($orderId: String!) {
    cancelOrder(orderId: $orderId) {
      success
    }
  }
`

const ORDER_STATUS = `
  subscription OrderStatus($orderId: String!) {
    orderStatusChanged(orderId: $orderId) {
      orderId
      status
      routingKey
      reason
    }
  }
`

const PROMOTION = `
  subscription Promotion($email: String!) {
    promotionGenerated(email: $email) {
      category
      discount
      message
    }
  }
`

interface OrderStatusData {
  orderStatusChanged: {
    orderId: string
    status: string
    routingKey: string | null
    reason: string | null
  }
}

interface PromotionData {
  promotionGenerated: { category: string; discount: number; message: string }
}

interface CancelOrderResponse {
  data?: { cancelOrder: { success: boolean } }
  errors?: { message: string }[]
}

const ROTULOS: Record<string, string> = {
  'Estoque Confirmado': 'Estoque confirmado',
  'Estoque Indisponível': 'Estoque indisponível',
  'Pagamento Aprovado': 'Pagamento aprovado',
  'Pagamento Recusado': 'Pagamento recusado',
  'Pedido Enviado': 'Pedido enviado',
  'Pedido Cancelado': 'Pedido cancelado',
}

const ERROS = ['Pagamento Recusado', 'Estoque Indisponível', 'Pedido Cancelado']
const INICIAIS = ['CRIADO', 'AGUARDANDO']

interface Props {
  orderId: string | null
  paymentUrl: string | null
  categorias: string[]
  onStatusChange?: () => void
}

export function StatusPedido({
  orderId,
  categorias,
  onStatusChange,
}: Props) {
  const [status, setStatus] = useState<string | null>(null)
  const [dialogEmail, setDialogEmail] = useState(false)
  const [emailInscrito, setEmailInscrito] = useState<string | null>(null)
  const [promocao, setPromocao] = useState<string | null>(null)

  useEffect(() => {
    setStatus(null)
  }, [orderId])

  useSubscription<OrderStatusData>(
    ORDER_STATUS,
    orderId ? { orderId } : null,
    ({ orderStatusChanged }) => {
      if (!INICIAIS.includes(orderStatusChanged.status)) {
        setStatus(orderStatusChanged.status)
      }
      onStatusChange?.()
    },
  )

  useSubscription<PromotionData>(
    PROMOTION,
    emailInscrito ? { email: emailInscrito } : null,
    ({ promotionGenerated }) => setPromocao(promotionGenerated.message),
  )

  async function cancelarPedido() {
    if (!orderId) return
    try {
      const res = await fetch('/graphql', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ query: CANCEL_ORDER, variables: { orderId } }),
      })

      const json: CancelOrderResponse = await res.json()

      if (json.errors?.length) throw new Error(json.errors[0].message)
      if (!json.data?.cancelOrder.success) throw new Error('Erro ao cancelar o pedido')
    } catch (e) {
      console.error(e instanceof Error ? e.message : 'Erro ao cancelar o pedido')
    }
  }

  const erro = status ? ERROS.includes(status) : false
  const aguardandoPagamento = status === 'Estoque Confirmado'

  return (
    <Card>
      <CardHeader>
        <div className="flex items-center justify-between gap-2">
          <div className="flex flex-wrap items-center gap-2">
            {orderId && status && (
              <>
                <CardTitle className="text-sm">Pedido {orderId}</CardTitle>
                <Badge
                  variant={erro ? 'destructive' : 'secondary'}
                  className={
                    erro
                      ? ''
                      : 'bg-green-50 text-green-700 dark:bg-green-950 dark:text-green-300'
                  }
                >
                  {ROTULOS[status] ?? status}
                </Badge>
                {aguardandoPagamento && (
                  <Button size="sm" variant="outline" onClick={cancelarPedido}>
                    Cancelar pedido
                  </Button>
                )}
              </>
            )}
            {promocao && <Badge variant="outline">{promocao}</Badge>}
          </div>
          <Button variant="default" onClick={() => setDialogEmail(true)}>
            Promoções
          </Button>
        </div>
      </CardHeader>

      <DialogEmail
        open={dialogEmail}
        onOpenChange={setDialogEmail}
        categorias={categorias}
        onInscricaoChange={(email) => {
          setEmailInscrito(email)
          if (!email) setPromocao(null)
        }}
      />
    </Card>
  )
}