import pika
import pg8000.dbapi as psycopg2
import json

def procesar_solicitud(ch, method, properties, body):
    datos = json.loads(body)
    solicitud_id = datos['id']
    curso_id = datos['curso_id']
    codigo_est = datos['codigo_estudiante']

    print(f"\n[RECIBIDO] Procesando inscripción UUID: {solicitud_id} | Curso: {curso_id} | Estudiante: {codigo_est}")

    conn = None
    try:
        conn = psycopg2.connect(
            host="localhost",
            database="universidad_electivos",
            user="admin",
            password="admin123"
        )
        cur = conn.cursor()

        # 1. Validar Idempotencia
        cur.execute("SELECT id FROM inscripciones WHERE id = %s;", (solicitud_id,))
        if cur.fetchone():
            print(f"[IDEMPOTENCIA - DUPLICADO] La solicitud {solicitud_id} ya fue procesada. Se ignora sin afectar cupos.")
            conn.rollback()
            ch.basic_ack(delivery_tag=method.delivery_tag)
            return

        # 2. Consultar cupos disponibles
        cur.execute("SELECT nombre, cupos_disponibles FROM cursos WHERE id = %s FOR UPDATE;", (curso_id,))
        curso = cur.fetchone()

        if not curso:
            print("[RECHAZO REGLA DE NEGOCIO] El curso no existe. Ejecutando ROLLBACK.")
            conn.rollback()
            ch.basic_ack(delivery_tag=method.delivery_tag)
            return

        nombre_curso, cupos = curso
        if cupos <= 0:
            print(f"[RECHAZO REGLA DE NEGOCIO - ROLLBACK] Sin cupos en '{nombre_curso}' (Cupos: {cupos}).")
            conn.rollback()
            ch.basic_ack(delivery_tag=method.delivery_tag)
            return

        # 3. Ejecutar inscripción y descontar cupo (Transacción atómica)
        cur.execute("UPDATE cursos SET cupos_disponibles = cupos_disponibles - 1 WHERE id = %s;", (curso_id,))
        cur.execute(
            "INSERT INTO inscripciones (id, curso_id, codigo_estudiante) VALUES (%s, %s, %s);",
            (solicitud_id, curso_id, codigo_est)
        )
        conn.commit()
        print(f"[EXITO - COMMIT] Estudiante {codigo_est} inscrito en '{nombre_curso}'. Cupos restantes: {cupos - 1}")
        ch.basic_ack(delivery_tag=method.delivery_tag)

    except psycopg2.InterfaceError as e:
        print(f"[FALLO TÉCNICO RECUPERABLE] Error de conexión a BD: {e}. Reencolando mensaje (NACK).")
        if conn:
            conn.rollback()
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
    except Exception as e:
        print(f"[ERROR INESPERADO] {e}. Ejecutando ROLLBACK.")
        if conn:
            conn.rollback()
        ch.basic_ack(delivery_tag=method.delivery_tag)
    finally:
        if conn:
            cur.close()
            conn.close()

conexion = pika.BlockingConnection(
    pika.ConnectionParameters(
        host='localhost',
        credentials=pika.PlainCredentials('admin', 'admin123')
    )
)
canal = conexion.channel()
canal.queue_declare(queue='solicitudes_inscripcion', durable=True)
canal.basic_qos(prefetch_count=1)
canal.basic_consume(queue='solicitudes_inscripcion', on_message_callback=procesar_solicitud, auto_ack=False)

print("[CONSUMIDOR INICIADO] Esperando solicitudes de inscripción en RabbitMQ...")
canal.start_consuming()
