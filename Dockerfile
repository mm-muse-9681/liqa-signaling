# سيرفر إشارات «لقاء» v3 — Docker
# لا يحتاج أي مكتبات خارجية: Python القياسية فقط.
FROM python:3.12-slim
WORKDIR /app
COPY server.py .
# الاستضافة تمرّر المنفذ عبر متغير PORT؛ السيرفر يقرأه تلقائياً.
EXPOSE 8765
CMD ["python3", "server.py"]
