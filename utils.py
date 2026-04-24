# utils.py
import logging
import os
import math
from time import time
from datetime import datetime, timedelta, timezone
import hashlib

import pandas as pd
import pyodbc
import requests


class EnvConfig:
    """
    Carregamento universal de variáveis de ambiente.
    Cada função informa quais chaves precisa.
    """

    @staticmethod
    def load(required_vars: list[str]) -> dict[str, str]:
        values: dict[str, str] = {}
        missing: list[str] = []

        for var in required_vars:
            val = os.environ.get(var)
            if val is None or str(val).strip() == "":
                missing.append(var)
            else:
                values[var] = val

        if missing:
            raise ValueError(f"Variáveis de ambiente obrigatórias ausentes: {', '.join(missing)}")

        return values


class HTTPClient:
    """
    Cliente HTTP para requisições a APIs externas.
    """

    @staticmethod
    def get_json(url: str, timeout: int = 300, headers: dict | None = None) -> dict | None:
        """
        Faz requisição GET e retorna JSON.
        
        Args:
            url: URL completa da requisição
            timeout: Timeout em segundos
            headers: Headers HTTP opcionais
        
        Returns:
            Dicionário com resposta JSON ou None em caso de erro
        """
        try:
            r = requests.get(url, timeout=timeout, headers=headers)
            r.raise_for_status()
            return r.json()
        except requests.exceptions.Timeout:
            logging.error(f"Timeout ao chamar: {url}")
            return None
        except requests.exceptions.HTTPError as e:
            logging.error(f"Erro HTTP {e.response.status_code} ao chamar: {url}")
            return None
        except requests.exceptions.RequestException:
            logging.exception(f"Erro na requisição: {url}")
            return None
        except ValueError:
            logging.error(f"Resposta não é JSON válido: {url}")
            return None

    @staticmethod
    def post_json(url: str, payload: dict, timeout: int = 600, headers: dict | None = None) -> dict | None:
        """
        Faz requisição POST com payload JSON.
        
        Args:
            url: URL completa da requisição
            payload: Dados a enviar no body
            timeout: Timeout em segundos
            headers: Headers HTTP opcionais
        
        Returns:
            Dicionário com resposta JSON ou None em caso de erro
        """
        try:
            if headers is None:
                headers = {}
            headers.setdefault('Content-Type', 'application/json')
            
            r = requests.post(url, json=payload, timeout=timeout, headers=headers)
            r.raise_for_status()
            return r.json()
        except requests.exceptions.Timeout:
            logging.error(f"Timeout ao chamar: {url}")
            return None
        except requests.exceptions.HTTPError as e:
            logging.error(f"Erro HTTP {e.response.status_code} ao chamar: {url}")
            return None
        except requests.exceptions.RequestException:
            logging.exception(f"Erro na requisição POST: {url}")
            return None
        except ValueError:
            logging.error(f"Resposta não é JSON válido: {url}")
            return None


class DataUtils:
    """
    Utilitários genéricos para DataFrames.
    """

    @staticmethod
    def md5_id_from_fields(row: pd.Series, fields: list[str]) -> str:
        """Gera ID único usando MD5 hash"""
        parts = []
        for f in fields:
            v = row.get(f, "")
            # Log do valor e tipo do campo
            #logging.info(f"Campo: {f}, Valor: {v}, Tipo: {type(v)}")

            processed_v = "" if pd.isna(v) else str(v)            
            parts.append(processed_v)
        
        key = "_".join(parts)
        return hashlib.md5(key.encode("utf-8")).hexdigest()

    @staticmethod
    def normalize_json_to_df(json_data: dict, id_fields: list[str] | None = None) -> pd.DataFrame:
        """
        Converte JSON para DataFrame e adiciona coluna 'id'.
        Espera um payload do tipo: {"data": [...]}
        
        Args:
            json_data: Dicionário com chave 'data' contendo lista de registros
            id_fields: Lista de campos para gerar o ID único
        
        Returns:
            DataFrame com coluna 'id' adicionada
        """
        if not json_data or "data" not in json_data or json_data["data"] is None:
            logging.warning("JSON vazio ou sem chave 'data'.")
            return pd.DataFrame()

        df = pd.json_normalize(json_data["data"])

        if id_fields:
            existing = [c for c in id_fields if c in df.columns]
            if not existing:
                raise ValueError(f"Nenhum dos campos de id_fields existe no DF: {id_fields}")
            df["id"] = df.apply(lambda r: DataUtils.md5_id_from_fields(r, existing), axis=1)

        return df

    @staticmethod
    def generate_sql_ddl(df: pd.DataFrame, table_name: str) -> str:
        """
        Gera um comando SQL CREATE TABLE com ID como PRIMARY KEY.
        Todas as colunas são criadas como NVARCHAR (exceto id).
        
        Args:
            df: DataFrame com os dados
            table_name: Nome da tabela (pode incluir schema, ex: marketing.tb_ads)
        
        Returns:
            String com o comando CREATE TABLE
        """
        if df.empty:
            return "-- DataFrame vazio. Não é possível gerar DDL."

        col_definitions = []
        
        # Garante que o 'id' seja a primeira coluna na definição se existir
        columns = list(df.columns)
        if 'id' in columns:
            columns.remove('id')
            columns.insert(0, 'id')

        for col in columns:
            # Lógica específica para a Chave Primária
            if col.lower() == 'id':
                # MD5 tem 32 caracteres. 50 é uma margem segura.
                sql_type = "NVARCHAR(50) NOT NULL PRIMARY KEY"
            else:
                # Tudo vira string - verifica tamanho máximo
                max_len = df[col].astype(str).str.len().max()
                
                if pd.isna(max_len) or max_len < 2:
                    sql_type = "NVARCHAR(255)"
                elif max_len < 255:
                    sql_type = "NVARCHAR(255)"
                elif max_len < 4000:
                    sql_type = "NVARCHAR(4000)"
                else:
                    sql_type = "NVARCHAR(MAX)"
            
            col_definitions.append(f"    [{col}] {sql_type}")

        # Adiciona coluna de controle se não existir no DF
        if 'updated_at' not in [c.lower() for c in columns]:
            col_definitions.append("    [updated_at] NVARCHAR(255)")

        # Montagem do Script
        ddl = f"CREATE TABLE {table_name} (\n"
        ddl += ",\n".join(col_definitions)
        ddl += "\n);"
        
        return ddl


class DatabaseService:
    """
    Serviço universal de Upsert (DataFrame -> SQL Server) via:
      1) criação de tabela temporária #TempView
      2) INSERT em chunks
      3) MERGE no destino usando id
    """

    def __init__(self, connection_string: str, *, tz_offset_hours: int = -3):
        self.connection_string = connection_string
        self.tz_offset_hours = tz_offset_hours

    def execute(self, query: str, params: tuple = ()):
        conn = pyodbc.connect(self.connection_string)
        cursor = conn.cursor()
        try:
            cursor.execute(query, params)
            conn.commit()
            logging.info(f"Query executada com sucesso: {query}")
        except Exception as e:
            logging.error(f"Erro ao executar query: {e}")
            raise
        finally:
            cursor.close()
            conn.close()

    def upsert(
        self, 
        df: pd.DataFrame, 
        table_name: str, 
        *, 
        chunk_size: int = 1000, 
        fast_executemany: bool = False
    ) -> None:
        """
        Realiza upsert mantendo tudo como string.
        
        Args:
            df: DataFrame com os dados
            table_name: Nome da tabela destino
            chunk_size: Tamanho dos lotes
            fast_executemany: Usar fast_executemany do pyodbc
        """
        if df is None or df.empty:
            logging.warning(f"[Upsert] DataFrame vazio para {table_name}. Pulando.")
            return

        if "id" not in df.columns:
            raise ValueError("DataFrame precisa conter a coluna 'id' para realizar MERGE/Upsert.")

        df = df.copy()

        # updated_at padronizado (ex: UTC-3)
        updated_at_value = (datetime.now(timezone.utc) + timedelta(hours=self.tz_offset_hours)).strftime("%Y-%m-%d %H:%M:%S")
        df["updated_at"] = updated_at_value

        df = df.fillna("None")
        df = df.astype(str)

        conn = pyodbc.connect(self.connection_string)
        cursor = conn.cursor()
        cursor.fast_executemany = fast_executemany

        try:
            start_time = time()

            # 1) Temp table
            self._create_temp_table(cursor, df)

            # 2) Insert chunks
            self._insert_temp_in_chunks(cursor, df, chunk_size=chunk_size)

            # 3) Merge
            self._merge_temp_into_target(cursor, df.columns.tolist(), table_name)

            conn.commit()
            logging.info(f"[Upsert] {table_name} OK em {time() - start_time:.2f}s ({len(df)} linhas).")

        except Exception:
            conn.rollback()
            logging.exception(f"[Upsert] Falha em {table_name}. Rollback executado.")
            raise
        finally:
            cursor.close()
            conn.close()

    def _create_temp_table(self, cursor, df: pd.DataFrame) -> None:
        """Cria tabela temporária com todas as colunas como NVARCHAR(MAX)"""
        cols_sql = ", ".join([f"[{c}] NVARCHAR(MAX)" for c in df.columns])
        cursor.execute(f"CREATE TABLE #TempView ({cols_sql});")
        logging.info(f"[Upsert] Tabela temporária criada com {len(df.columns)} colunas.")

    def _insert_temp_in_chunks(self, cursor, df: pd.DataFrame, *, chunk_size: int) -> None:
        """Insere dados em chunks na tabela temporária"""
        cols = df.columns.tolist()
        cols_sql = ", ".join([f"[{c}]" for c in cols])
        placeholders = ", ".join(["?" for _ in cols])
        insert_sql = f"INSERT INTO #TempView ({cols_sql}) VALUES ({placeholders})"

        total = len(df)
        num_chunks = math.ceil(total / chunk_size)

        for i in range(num_chunks):
            start = i * chunk_size
            end = min(start + chunk_size, total)
            chunk = df.iloc[start:end]

            # Converte para tuplas
            data = [tuple(r) for r in chunk.itertuples(index=False, name=None)]
            
            try:
                cursor.executemany(insert_sql, data)
                logging.info(f"[Upsert] Chunk {i+1}/{num_chunks} inserido ({len(chunk)} linhas).")
            except Exception as e:
                logging.error(f"[Upsert] Erro no chunk {i+1}/{num_chunks}: {e}")
                # Verifica colunas problemáticas
                for col in chunk.columns:
                    max_len = chunk[col].str.len().max()
                    if max_len > 4000:
                        logging.error(f"Coluna problemática: {col} com comprimento {max_len}")
                raise

    def _merge_temp_into_target(self, cursor, columns: list[str], table_name: str) -> None:
        """Executa MERGE da tabela temporária para a tabela destino"""
        cols_sql = ", ".join([f"[{c}]" for c in columns])
        source_cols_sql = ", ".join([f"source.[{c}]" for c in columns])

        update_set = ", ".join([f"target.[{c}] = source.[{c}]" for c in columns if c != "id"])

        merge_sql = f"""
        MERGE INTO {table_name} AS target
        USING #TempView AS source
            ON target.[id] = source.[id]
        WHEN MATCHED THEN
            UPDATE SET {update_set}
        WHEN NOT MATCHED THEN
            INSERT ({cols_sql}) VALUES ({source_cols_sql});
        """
        
        try:
            cursor.execute(merge_sql)
            logging.info(f"[Upsert] MERGE executado com sucesso.")
        except Exception as e:
            logging.error(f"[Upsert] Erro no MERGE: {e}")
            raise
