import random
import pandas as pd
from faker import Faker

# ---------- Settings ----------
N = 20000
SEED = 42
CITIES = ["الرياض", "جدة", "مكة المكرمة", "المدينة المنورة", "الدمام",
          "الخبر", "الطائف", "تبوك", "أبها", "بريدة"]

random.seed(SEED)
Faker.seed(SEED)
fake_ar = Faker("ar_SA")
fake_en = Faker("en_US")

def digits(k):
    return "".join(random.choices("0123456789", k=k))

def national_id():
    return random.choice("12") + digits(9)

def phone():
    return "05" + digits(8)

def iban():
    return "SA" + digits(22)

NOTES = [
    "عميل مميز", "يفضل التواصل صباحا", "تم تحديث العنوان",
    "طلب فاتورة ضريبية", "لا توجد ملاحظات", "عميل جديد من حملة التسويق",
    "يفضل التوصيل مساء", "تمت المتابعة مع العميل",
]

def note():
    text = random.choice(NOTES)
    if random.random() < 0.15:
        alt = random.choice(["05" + digits(8), "+9665" + digits(8)])
        text += " - رقم بديل " + alt
    return text

# ---------- customers ----------
customers = pd.DataFrame({
    "customer_id": range(1, N + 1),
    "full_name": [fake_ar.name() for _ in range(N)],
    "national_id": [national_id() for _ in range(N)],
    "phone": [phone() for _ in range(N)],
    "email": [fake_en.email() for _ in range(N)],
    "city": [random.choice(CITIES) for _ in range(N)],
    "col7": [iban() for _ in range(N)],
    "notes": [note() for _ in range(N)],
    "signup_date": [fake_en.date_between(start_date="-5y", end_date="today") for _ in range(N)],
    "birth_date": [fake_en.date_of_birth(minimum_age=18, maximum_age=70) for _ in range(N)],
})

# ---------- orders ----------
orders = pd.DataFrame({
    "order_id": range(1, N + 1),
    "customer_id": [random.randint(1, N) for _ in range(N)],
    "order_amount": [round(random.uniform(10, 5000), 2) for _ in range(N)],
    "order_date": [fake_en.date_between(start_date="-2y", end_date="today") for _ in range(N)],
    "delivery_address": [fake_ar.address().replace("\n", " ") for _ in range(N)],
    "card_last4": [digits(4) for _ in range(N)],
    "status": [random.choice(["completed", "pending", "cancelled", "shipped"]) for _ in range(N)],
})

# ---------- ground truth ----------
gt_rows = [
    ("customers", "customer_id", "No", "Low"),
    ("customers", "full_name", "Yes", "Medium"),
    ("customers", "national_id", "Yes", "High"),
    ("customers", "phone", "Yes", "Medium"),
    ("customers", "email", "Yes", "Medium"),
    ("customers", "city", "No", "Low"),
    ("customers", "col7", "Yes", "High"),
    ("customers", "notes", "Yes", "Medium"),
    ("customers", "signup_date", "No", "Low"),
    ("customers", "birth_date", "Yes", "Medium"),
    ("orders", "order_id", "No", "Low"),
    ("orders", "customer_id", "No", "Low"),
    ("orders", "order_amount", "No", "Low"),
    ("orders", "order_date", "No", "Low"),
    ("orders", "delivery_address", "Yes", "Medium"),
    ("orders", "card_last4", "Yes", "High"),
    ("orders", "status", "No", "Low"),
]
ground_truth = pd.DataFrame(gt_rows, columns=["table", "column", "is_pii", "sensitivity"])

# ---------- save ----------
customers.to_csv("customers.csv", index=False, encoding="utf-8-sig")
orders.to_csv("orders.csv", index=False, encoding="utf-8-sig")
ground_truth.to_csv("ground_truth.csv", index=False, encoding="utf-8-sig")

print(f"Saved customers.csv ({len(customers)} rows), orders.csv ({len(orders)} rows), ground_truth.csv ({len(ground_truth)} columns)")
