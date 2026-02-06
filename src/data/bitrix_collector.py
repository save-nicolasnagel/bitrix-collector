import os
import pandas as pd
import requests
import logging

from datetime import datetime, timezone, timedelta
from typing import Dict, List, Any, Optional
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.database.db_connection import Database

logger = logging.getLogger(__name__)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(name)s | %(levelname)s | %(message)s'
)

load_dotenv()

class BitrixCollector:
    """Classe responsável por fazer a Coleta de Dados da API do Bitrix24."""

    def __init__(
        self,
        tables: Optional[List[str]] = None,
        timeout: int = 30,
        max_retries: int = 3,
        backoff: float = 0,
        db_conn: Optional[Database] = None 
    ) -> None:
        
        self.db_conn = db_conn or Database()
        
        self.SERVER_ADDRESS = os.getenv('SERVER_ADDRESS')
        self.SECRET_KEY = os.getenv('SECRET_KEY')
        self.RELATIVE_PATH = os.getenv('RELATIVE_PATH')
        self.SMART_PROCCESS_ID = os.getenv('SMART_PROCESS_ID')

        self.URL = f'https://{self.SERVER_ADDRESS}/{self.RELATIVE_PATH}'

        self.tables = tables or ['user', 'crm_deal', 'crm_deal_stage_history', 'crm_company']
        self.timeout = timeout

        self.session = requests.Session()

        retry = Retry(
            total=max_retries,
            backoff_factor=backoff,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=('GET'),
            raise_on_status=False
        )

        adapter = HTTPAdapter(max_retries=retry)
        self.session.mount('http://', adapter)
        self.session.mount('https://', adapter)

    def start(self) -> None:
        """Inicia a Pipeline de Dados."""
        logger.info('Iniciando Pipeline de Dados...')

        start_date = datetime.now()
        try:
            data = self.get_data()
            data = self.transform_data(data)
            data = self.load_data(data)

            end_time = datetime.now()
            pipeline_time = (end_time - start_date).total_seconds()

            logger.info(f'Pipeline concluída com sucesso em {pipeline_time:.2f}s')

        except Exception as e:
            logger.error(f'Erro ao executar a Pipeline: {str(e)}')
            raise

    def get_data(self) -> Dict[str, Any]:
        """
        Coleta os Dados do Bitrix e salva em um 
        
        Returns:
            Dict(str, Any): Dicionário com nome da tabela e conteúdo em JSON.
        """
        logger.info('Iniciando Coleta de Dados...')

        data: Dict[str, Any] = {}

        for table in self.tables:
            params = {'token': self.SECRET_KEY, 'table': table}

            try:
                response = self.session.get(self.URL, params=params, timeout=self.timeout)
                response.raise_for_status()
                content = response.json()
                data[table] = content

                logger.info(f'Tabela {table} coletada com sucesso')

            except requests.RequestException as e:
                logger.exception(f'Falha ao coletar a tabela {table}: {e}')
                raise

        return data

    def transform_data(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Transforma os dados para salvar no Banco de Dados.
        
        Args:
            data (Dict[str, Any]): Dicionário com nome do arquivo e conteúdo.

        Returns:
            Dict(str, Any): Dicionário com nome do arquivo e dados transformados.
        """
        logger.info('Iniciando transformação de Dados...')

        transformed_data: Dict[str, Any] = {}

        if not data or data is None:
            logger.warning('Transformação cancelada. Nenhum dado foi passado.')
            raise ValueError('data não poder estar vazio ou ser None.')
        
        try:
            for table_name, content in data.items():

                columns = [name.lower() for name in content[0]]
                rows = content[1:]

                new_data = [dict(zip(columns, row)) for row in rows]

                transformed_data[table_name] = new_data
                logger.info(f'{table_name} arquivo transformado com sucesso.')
        
        except Exception as e:
            logger.error(f'Erro ao transformar dados: {str(e)}')
            raise

        return transformed_data

    def load_data(self, transformed_data: Dict[str, Any]) -> None:
        """Insere os Dados no Banco de Dados.
        
        Args:
            transformed_data (Dict[str, Any]): Dicionário com nome do arquivo e dados transformados

        Returns:
            None: Mensagem de sucesso, se erro, mensagem de erro.
        """
        logger.info('Inserindo Dados no Banco de Dados...')

        if not transformed_data or transformed_data is None:
            logger.warning('Inserção cancelada, nenhum dado foi passado.')
            raise ValueError('transformed_data não pode estar vazio ou ser None.')
        
        BR_TZ = timezone(timedelta(hours=-3))
        
        try:
            for name, content in transformed_data.items():
                table_name = f'raw_{name}'
                df = pd.DataFrame(content)
                df['inserted_at'] = datetime.now(timezone.utc).astimezone(BR_TZ)
                self.db_conn.insert_data(df, table_name)

        except Exception as e:
            logger.error(f'Erro ao Inserir Dados: {str(e)}')
            raise