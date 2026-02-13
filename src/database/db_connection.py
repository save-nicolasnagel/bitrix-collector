import os
import pandas as pd
import logging

from dotenv import load_dotenv
from urllib.parse import quote_plus

from sqlalchemy import create_engine

load_dotenv()

logger = logging.getLogger(__name__)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(name)s | %(levelname)s | %(message)s'
)

class AzureDataBase:
    def __init__(self) -> None:
        
        self.db_user = os.getenv('DB_USER')
        self.db_pass = os.getenv('DB_PASS')
        self.db_server = os.getenv('DB_SERVER')
        self.db_port = os.getenv('DB_PORT')
        self.db_name = os.getenv('DB_NAME')

        self.params = quote_plus(
            f"DRIVER={{ODBC Driver 18 for SQL Server}};"
            f"SERVER={self.db_server};"
            f"DATABASE={self.db_name};"
            f"UID={self.db_user};"
            f"PWD={self.db_pass};"
            f"Encrypt=yes;"
            f"TrustServerCertificate=no;"
            f"Connection Timeout=120;"
            f"Login Timeout=120;"
            f"MultipleActiveResultSets=True;"
        )

        self.conn_string = f'mssql+pyodbc:///?odbc_connect={self.params}'
        self.engine = create_engine(
            self.conn_string,
            pool_pre_ping=True,
            pool_size=5,
            max_overflow=10,
            pool_recycle=1800,
            pool_timeout=120,
            connect_args={'timeout': 120, 'connection_timeout': 120},
            echo=False,
        )

    def insert_data(self, data: pd.DataFrame, table_name: str) -> None:
        logger.info('Iniciando Inserção de Dados...')

        if data.empty:
            raise ValueError('data não pode estar vazio ou ser None.')
        
        if table_name is None:
            raise ValueError('table_name não pode ser vazio ou None.')
        
        with self.engine.begin() as conn:
            
            try:
                df = data.to_sql(
                    name=table_name,
                    con=conn,
                    index=False,
                    if_exists='replace',
                    chunksize=1000
                )

                logger.info(f'{table_name} atualizada com sucesso.')
            
            except Exception as e:
                logger.error(f'Erro ao inserir Dados: {str(e)}')
                raise

        self.engine.dispose()