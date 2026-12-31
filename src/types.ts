export interface OrderInput {
  orderId: string;
  customerEmail: string;
  item: string;
  quantity: number;
  amount: number;
}

export interface PaymentResult {
  paid: boolean;
  transactionId: string;
  amount: number;
}

export interface InventoryResult {
  reserved: boolean;
  item: string;
  quantity: number;
}

export interface FinalizeOrderResult {
  orderId: string;
  status: "completed";
  payment?: PaymentResult;
  inventory?: InventoryResult;
  completedAt: string;
}
