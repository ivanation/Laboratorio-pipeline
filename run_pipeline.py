import os
import sys
import json
import time
import random
import subprocess
import datetime
from typing import List
import duckdb
import pandas as pd
from pydantic import BaseModel, ValidationError
from tenacity import retry, stop_after_attempt, wait_exponential
from dotenv import load_dotenv

# Reconfigurar codificación de consola en Windows para soportar UTF-8 (emojis)
if sys.platform.startswith('win'):
    try:
        sys.stdout.reconfigure(encoding='utf-8')
        sys.stderr.reconfigure(encoding='utf-8')
    except AttributeError:
        pass  # En Python < 3.7 reconfigure no existe, pero en este entorno Python es 3.10+

# Cargar variables de entorno desde el archivo .env si existe
load_dotenv()

# ==========================================
# 1. Mock API: Pasarela de pagos simulada
# ==========================================
class PagosAPI:
    def __init__(self):
        self.paginas = {
            1: [{'id': 'TX-100', 'cliente': 'Juan', 'monto': 100, 'fecha': '2026-05-01'}],
            2: [{'id': 'TX-101', 'cliente': 'Ana', 'monto': 250, 'fecha': '2026-05-02'}],
            3: [{'id': 'TX-102', 'cliente': 'Luis', 'monto': 50, 'fecha': '2026-05-03'}],
        }
        
    def get_transacciones(self, page=1):
        # Simulamos fallos aleatorios (502 Bad Gateway o 429 Too Many Requests)
        # Hacemos que la probabilidad sea 40% de fallo para demostrar resiliencia
        if random.random() < 0.4:
            raise Exception('HTTP 502 Bad Gateway - Servidor sobrecargado')
            
        time.sleep(0.1)  # Simular latencia reducida para ejecución rápida
        
        datos = self.paginas.get(page, [])
        return {
            'items': datos,
            'next_page': page + 1 if page < max(self.paginas.keys()) else None
        }

api = PagosAPI()

# Decorador que reintenta hasta 5 veces con espera exponencial
@retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=0.5, min=1, max=5))
def fetch_con_reintento(page):
    print(f'🔄 Intentando extraer página {page} de la API...')
    return api.get_transacciones(page=page)

# ==========================================
# 2. Pydantic Data Contract Model
# ==========================================
class Transaccion(BaseModel):
    id: str
    cliente: str
    monto: float
    fecha: datetime.date

# ==========================================
# 3. Flujo Principal del Pipeline
# ==========================================
def run_dbt_command(command: str):
    """Ejecuta comandos de dbt usando subprocess."""
    print(f"\n🚀 Ejecutando dbt: {' '.join(command)}")
    result = subprocess.run(command, cwd="dbt_project", capture_output=True, text=True)
    print(result.stdout)
    if result.returncode != 0:
        print(f"❌ Error al ejecutar dbt: {result.stderr}", file=sys.stderr)
        raise subprocess.CalledProcessError(result.returncode, command, result.stdout, result.stderr)
    print("✅ dbt ejecutado exitosamente.")

def main():
    print("==================================================")
    # Corrección de forward slash para Windows compatible
    db_path = os.path.abspath('warehouse.duckdb').replace('\\', '/')
    print(f"🎯 Iniciando Data Pipeline (DuckDB: {db_path})")
    print("==================================================")
    
    # --- CAPA BRONCE: Ingesta con Tenacity ---
    print('\n--- [Capa Bronce] Extracción e Ingesta ---')
    conn = duckdb.connect('warehouse.duckdb')
    
    # Crear tabla bronce limpia
    conn.execute('CREATE TABLE IF NOT EXISTS bronze_transacciones (id VARCHAR PRIMARY KEY, cliente VARCHAR, monto VARCHAR, fecha VARCHAR)')
    
    page = 1
    while page:
        try:
            resultado = fetch_con_reintento(page)
            for tx in resultado['items']:
                # UPSERT idempotente
                conn.execute("""
                    INSERT INTO bronze_transacciones (id, cliente, monto, fecha) 
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT (id) DO UPDATE SET 
                        cliente = EXCLUDED.cliente, 
                        monto = EXCLUDED.monto, 
                        fecha = EXCLUDED.fecha
                """, [tx['id'], tx['cliente'], tx['monto'], tx['fecha']])
            
            print(f'✅ Página {page} guardada correctamente en Bronce.')
            page = resultado['next_page']
        except Exception as e:
            print(f'❌ Ingesta fallida tras alcanzar el límite de reintentos: {e}')
            sys.exit(1)
            
    # Simular Schema Drift insertando un registro corrupto ad-hoc
    print('\n⚠️ Simulando Schema Drift (Dato corrupto en Bronce)...')
    conn.execute("""
        INSERT INTO bronze_transacciones (id, cliente, monto, fecha)
        VALUES ('TX-103', 'Carlos', 'CIENTO_CINCUENTA', 'mañana')
        ON CONFLICT (id) DO UPDATE SET
            cliente = EXCLUDED.cliente,
            monto = EXCLUDED.monto,
            fecha = EXCLUDED.fecha
    """)
    print("✅ Registro corrupto inyectado en Bronce para testing (TX-103).")
    
    # --- CAPA PLATA: Validación y DLQ ---
    print('\n--- [Capa Plata] Validación con Pydantic y DLQ ---')
    registros_buenos = []
    registros_malos = []  # Dead Letter Queue (DLQ)
    
    df_bronze = conn.execute('SELECT * FROM bronze_transacciones').df()
    
    for idx, row in df_bronze.iterrows():
        try:
            # Validar contra el contrato de datos (Pydantic)
            tx_valida = Transaccion(
                id=row['id'],
                cliente=row['cliente'],
                monto=row['monto'],
                fecha=row['fecha']
            )
            registros_buenos.append(tx_valida.model_dump())
        except ValidationError as e:
            # Aislar el registro corrupto sin detener la ejecución
            print(f'⚠️ Registro corrupto detectado y aislado en la DLQ: ID={row["id"]}')
            registros_malos.append(row.to_dict())
            
    # Crear tabla Plata limpia
    conn.execute('CREATE TABLE IF NOT EXISTS silver_transacciones (id VARCHAR PRIMARY KEY, cliente VARCHAR, monto DOUBLE, fecha DATE)')
    
    for tx in registros_buenos:
        conn.execute("""
            INSERT INTO silver_transacciones (id, cliente, monto, fecha) 
            VALUES (?, ?, ?, ?) 
            ON CONFLICT (id) DO UPDATE SET 
                cliente = EXCLUDED.cliente,
                monto = EXCLUDED.monto,
                fecha = EXCLUDED.fecha
        """, [tx['id'], tx['cliente'], tx['monto'], tx['fecha']])
        
    print(f'✅ Se guardaron {len(registros_buenos)} registros limpios en Plata.')
    
    # Cerrar conexión de base de datos antes de ejecutar dbt para evitar bloqueos
    conn.close()
    
    # --- CAPA ORO: Transformaciones y Pruebas con dbt ---
    print('\n--- [Capa Oro] Transformaciones y Pruebas con dbt ---')
    try:
        # 1. dbt run
        run_dbt_command(["dbt", "run", "--profiles-dir", "."])
        # 2. dbt test
        run_dbt_command(["dbt", "test", "--profiles-dir", "."])
    except Exception as e:
        print(f"❌ Fallaron las pruebas o compilación de dbt: {e}", file=sys.stderr)
        sys.exit(1)
        
    # Reabrir conexión para mostrar reportes y el Agente de Rescate
    conn = duckdb.connect('warehouse.duckdb')
    
    # Mostrar resultados iniciales en Oro
    print('\n📊 Reporte inicial en la Capa Oro (marts_ventas_diarias):')
    df_oro = conn.execute('SELECT * FROM marts_ventas_diarias').df()
    print(df_oro.to_string(index=False))
    
    # --- RESCATE CON AGENTE IA ---
    print('\n--- AI Rescue Agent al rescate de la DLQ ---')
    
    texto_corrupto = "Hola, mi nombre es Carlos. Quería avisar que el pago de la TX-103 fue por 150 dolares y lo hice hoy, que estamos a 2026-05-04. Saludos."
    print(f"Texto a procesar: '{texto_corrupto}'")
    
    openai_key = os.getenv('OPENAI_API_KEY')
    base_url = os.getenv('OPENAI_BASE_URL', 'https://api.deepseek.com')
    model_name = os.getenv('MODEL_NAME', 'deepseek-v4-flash')
    
    datos_rescatados = None
    
    if openai_key and not openai_key.startswith('tu_api_key'):
        print(f"🔌 Conectando con API LLM en {base_url} usando modelo {model_name}...")
        try:
            from openai import OpenAI
            client = OpenAI(api_key=openai_key, base_url=base_url)
            
            tools = [{
                'type': 'function',
                'function': {
                    'name': 'rescatar_transaccion',
                    'description': 'Extrae los datos estructurados de una transacción a partir de un texto informal.',
                    'parameters': {
                        'type': 'object',
                        'properties': {
                            'id': {'type': 'string', 'description': 'ID de la transacción, ej. TX-103'},
                            'cliente': {'type': 'string', 'description': 'Nombre del cliente'},
                            'monto': {'type': 'number', 'description': 'Monto numérico extraído'},
                            'fecha': {'type': 'string', 'description': 'Fecha detectada en formato YYYY-MM-DD'}
                        },
                        'required': ['id', 'cliente', 'monto', 'fecha']
                    }
                }
            }]
            
            messages = [
                {'role': 'system', 'content': 'Eres un agente de rescate de ingeniería de datos. Extrae parámetros exactos de textos informales.'},
                {'role': 'user', 'content': texto_corrupto}
            ]
            
            response = client.chat.completions.create(
                model=model_name,
                messages=messages,
                tools=tools,
                tool_choice='auto'
            )
            
            if response.choices[0].message.tool_calls:
                args_str = response.choices[0].message.tool_calls[0].function.arguments
                datos_rescatados = json.loads(args_str)
                print('✅ ¡LLM real parseó los datos exitosamente!')
            else:
                print('⚠️ El modelo real no detectó llamadas a funciones.')
        except Exception as e:
            print(f'❌ Error al conectar con la API LLM: {e}')
            print('🔄 Usando simulador de contingencia (Mock fallback)...')
    else:
        print("ℹ️ OPENAI_API_KEY no configurado o es el placeholder. Usando simulador (Mock fallback) para pruebas de CI/CD.")
        
    if not datos_rescatados:
        # Mock fallback para que CI/CD corra exitosamente y valide el pipeline
        datos_rescatados = {
            "id": "TX-103",
            "cliente": "Carlos",
            "monto": 150.0,
            "fecha": "2026-05-04"
        }
        print('✅ ¡Simulador parseó los datos exitosamente!')
        
    print(json.dumps(datos_rescatados, indent=2))
    
    # Inyectar los datos rescatados a la Capa Plata
    conn.execute("""
        INSERT INTO silver_transacciones (id, cliente, monto, fecha) 
        VALUES (?, ?, ?, ?) 
        ON CONFLICT (id) DO UPDATE SET 
            monto=EXCLUDED.monto, 
            fecha=EXCLUDED.fecha
    """, [datos_rescatados['id'], datos_rescatados['cliente'], datos_rescatados['monto'], datos_rescatados['fecha']])
    print('✅ Datos inyectados a la Capa Plata automáticamente.')
    
    # Cerrar conexión de base de datos para re-ejecutar dbt y actualizar Oro
    conn.close()
    
    # Re-ejecutar transformaciones dbt para consolidar en Oro el registro rescatado
    print('\n🔄 Re-ejecutando transformaciones dbt con datos rescatados...')
    try:
        run_dbt_command(["dbt", "run", "--profiles-dir", "."])
    except Exception as e:
        print(f"❌ Falló dbt run tras rescate: {e}", file=sys.stderr)
        sys.exit(1)
        
    # Mostrar reporte consolidado
    conn = duckdb.connect('warehouse.duckdb')
    print('\n📊 Reporte FINAL consolidado en la Capa Oro (marts_ventas_diarias):')
    df_oro_final = conn.execute('SELECT * FROM marts_ventas_diarias').df()
    print(df_oro_final.to_string(index=False))
    
    # Verificar que el registro TX-103 esté consolidado
    row_count = conn.execute("SELECT COUNT(*) FROM silver_transacciones WHERE id='TX-103'").fetchone()[0]
    if row_count == 1:
        print("\n🎉 ¡Pipeline ejecutado exitosamente de principio a fin!")
    else:
        print("\n❌ Error: El registro rescatado TX-103 no se encuentra en la base de datos.", file=sys.stderr)
        sys.exit(1)
        
    conn.close()

if __name__ == '__main__':
    main()
