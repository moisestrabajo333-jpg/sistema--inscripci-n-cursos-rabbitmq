import pika
import json
import uuid

conexion = pika.BlockingConnection(
    pika.ConnectionParameters(
        host='localhost',
        credentials=pika.PlainCredentials('admin', 'admin123')
    )
)
canal = conexion.channel()
canal.queue_declare(queue='solicitudes_inscripcion', durable=True)

print("\n--- PRODUCTOR: SOLICITUD DE INSCRIPCIÓN ---")
curso_id = int(input("ID del curso electivo (1: IA, 2: Nube, 3: Seguridad): "))
codigo_est = input("Código del estudiante: ")
uuid_manual = input("Pegue un UUID existente para probar duplicado (o presione Enter para nuevo): ").strip()

solicitud_id = uuid_manual if uuid_manual else str(uuid.uuid4())

mensaje = {
    "id": solicitud_id,
    "curso_id": curso_id,
    "codigo_estudiante": codigo_est
}

canal.basic_publish(
    exchange='',
    routing_key='solicitudes_inscripcion',
    body=json.dumps(mensaje),
    properties=pika.BasicProperties(delivery_mode=2)
)

print(f"\n[ENVIADO A RABBITMQ] Solicitud generada:\n{json.dumps(mensaje, indent=2)}")
conexion.close()
