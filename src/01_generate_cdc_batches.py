import json
import os


def generate_batches():
    os.makedirs("data/incoming/day_1", exist_ok=True)
    os.makedirs("data/incoming/day_2", exist_ok=True)

    # Lote Día 1: Carga inicial de pedidos
    day_1_orders = [
        {"order_id": "ORD-1001", "customer_id": "CUST-01", "amount": 120.50, "status": "PENDING", "updated_at": "2026-12-01 09:00:00"},
        {"order_id": "ORD-1002", "customer_id": "CUST-02", "amount": 85.00, "status": "PENDING", "updated_at": "2026-12-01 10:15:00"},
        {"order_id": "ORD-1003", "customer_id": "CUST-03", "amount": 250.00, "status": "PAID", "updated_at": "2026-12-01 11:30:00"},
    ]

    # Lote Día 2: Actualizaciones (CDC) + Nuevos pedidos
    day_2_orders = [
        # ORD-1001 cambió de PENDING a SHIPPED (debe actualizarse, no duplicarse)
        {"order_id": "ORD-1001", "customer_id": "CUST-01", "amount": 120.50, "status": "SHIPPED", "updated_at": "2026-12-02 08:20:00"},
        # ORD-1002 fue cancelado
        {"order_id": "ORD-1002", "customer_id": "CUST-02", "amount": 85.00, "status": "CANCELLED", "updated_at": "2026-12-02 09:45:00"},
        # Nuevos pedidos del Día 2
        {"order_id": "ORD-1004", "customer_id": "CUST-04", "amount": 49.99, "status": "PAID", "updated_at": "2026-12-02 12:00:00"},
        {"order_id": "ORD-1005", "customer_id": "CUST-01", "amount": 310.00, "status": "PAID", "updated_at": "2026-12-02 14:10:00"},
    ]

    with open("data/incoming/day_1/orders.json", "w", encoding="utf-8") as f:
        for row in day_1_orders:
            f.write(json.dumps(row) + "\n")

    with open("data/incoming/day_2/orders.json", "w", encoding="utf-8") as f:
        for row in day_2_orders:
            f.write(json.dumps(row) + "\n")

    print("Lotes CDC generados exitosamente en data/incoming/day_1 y day_2.")


if __name__ == "__main__":
    generate_batches()