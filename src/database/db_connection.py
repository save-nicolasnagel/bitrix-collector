import os
import pandas as pd
import logging

from dotenv import load_dotenv
from urllib.parse import quote_plus
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import NullPool

logger = logging.getLogger(__name__)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(name)s | %(levelname)s | %(message)s'
)

class Database:
    """Azure SQL Database Connection."""

    def __init__(self) -> None:
        load_dotenv()

        self.db_user = os.getenv('DB_USER')
        self.db_pass = os.getenv('DB_PASS')
        self.db_server = os.getenv('DB_SERVER')
        self.db_port = os.getenv('DB_PORT')
        self.db_name = os.getenv('DB_NAME')

        params = quote_plus(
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

        self.conn_string = f'mssql+pyodbc:///?odbc_connect={params}'

        self.engine = create_engine(
            self.conn_string,
            poolclass=NullPool,
            fast_executemany=True,
            echo=False
        )
        self._Session = sessionmaker(bind=self.engine, autoflush=False)

    def insert_data(
            self,
            df: pd.DataFrame,
            table_name: str,
            key_columns: list,
            chunksize: int = 1000
    ) -> None:
        """
        Insere os Dados no Banco de Dados.
        
        Args:
            df (pd.DataFrame): DataFrame com os Dados.
            table_name (str): Nome da tabela que será salvo no Banco.

        Returns:
            None: Mensagem de sucesso, se erro, mensagem de erro.
        """
        logger.info('Inserindo Dados no Banco...')
        
        all_columns = df.columns.to_list()
        update_columns = [col for col in all_columns if col not in key_columns]

        on_condition = ' AND '.join([f'target.{col} = source.{col}' for col in key_columns])
        update_set = ',\n                    '.join()

