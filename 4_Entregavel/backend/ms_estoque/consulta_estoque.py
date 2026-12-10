import csv
import os
import strawberry
from fastapi import FastAPI
from strawberry.fastapi import GraphQLRouter

CAMINHO_CSV = os.path.join(os.path.dirname(os.path.abspath(__file__)), "database.csv")

@strawberry.type
class Product:
    id: str
    name: str
    price: float
    category: str
    stock: int

def ler_produtos() -> list[Product]:
    with open(CAMINHO_CSV, encoding="utf-8-sig", newline="") as f:
        return [
            Product(
                id=str(l["id"]),
                name=l["name"],
                price=float(l["price"]),
                category=l["category"],
                stock=int(l["stock"]),
            )
            for l in csv.DictReader(f)
        ]

@strawberry.type
class Query:
    @strawberry.field
    def products(self, only_in_stock: bool = True) -> list[Product]:
        produtos = ler_produtos()
        if only_in_stock:
            produtos = [p for p in produtos if p.stock > 0]
        return produtos

schema = strawberry.Schema(query=Query)

app = FastAPI()
app.include_router(GraphQLRouter(schema), prefix="/graphql")

if __name__ == '__main__':
    app.run(port=5001)