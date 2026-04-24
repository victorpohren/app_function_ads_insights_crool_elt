import logging
import os
import shutil
from datetime import datetime, timedelta
from pathlib import Path
import azure.functions as func
from dbt.cli.main import dbtRunner, dbtRunnerResult
import pandas as pd

from utils import EnvConfig, DataUtils, DatabaseService, HTTPClient

app = func.FunctionApp()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

def update_etl_watermark(db: DatabaseService, function_name: str):
    query = """
    MERGE raw_ads.etl_watermark AS target
    USING (SELECT ? AS function_name, ? AS last_run) AS source
    ON target.function_name = source.function_name
    WHEN MATCHED THEN
        UPDATE SET last_run = source.last_run
    WHEN NOT MATCHED THEN
        INSERT (function_name, last_run) VALUES (source.function_name, source.last_run);
    """
    params = (function_name, datetime.utcnow() - timedelta(hours=3))
    db.execute(query, params)
    logging.info(f"ETL watermark updated for function '{function_name}' at {params[1]}")

# ============================================================
# FUNCTION 1: Ingestão Ads Insights (chamada pelo ADF - passo 1)
# ============================================================
@app.route(route="ingestao_ads", auth_level=func.AuthLevel.FUNCTION)
def ingestao_ads_insights(req: func.HttpRequest) -> func.HttpResponse:
    start = datetime.now()
    logging.info(f"==== INÍCIO INGESTÃO: {start.strftime('%Y-%m-%d %H:%M:%S')} ====")
    try:
        env = EnvConfig.load(["API_TOKEN_WINDSOR", "CONNECTION_STRING", "WINDSOR_ACCOUNTS","DATE_PRESET"])
        db = DatabaseService(env["CONNECTION_STRING"])

        date_preset     = env["DATE_PRESET"]
        select_accounts = env["WINDSOR_ACCOUNTS"]
        fields_ad       = "account_name,actions_onsite_conversion_messaging_conversation_started_7d,ad_group_id,ad_group_name,ad_id,ad_name,adset_id,adset_name,campaign,campaign_id,clicks,conversions,datasource,date,impressions,spend,status"
        url_ad          = f"https://connectors.windsor.ai/all?api_key={env['API_TOKEN_WINDSOR']}&date_preset={date_preset}&fields={fields_ad}&select_accounts={select_accounts}"

        raw_ad = HTTPClient.get_json(url_ad)
        if not raw_ad: return func.HttpResponse("Falha na extração.", status_code=500)

        id_fields=["date", "ad_id", "ad_group_id", "adset_id", "campaign_id"]
        df_ad = DataUtils.normalize_json_to_df(raw_ad, id_fields=id_fields)
        if df_ad.empty: 
            return func.HttpResponse("DataFrame vazio.", status_code=204)
        else:
            logging.info(f"Tabela processada com shape: {df_ad.shape}")

        db.upsert(df_ad, "raw_ads.tb_ad_insights")

        update_etl_watermark(db, "ingestao_ads_insights")

        duration = (datetime.now() - start).total_seconds()
        logging.info(f"==== INGESTÃO CONCLUÍDA EM {duration:.2f}s ====")
        return func.HttpResponse("Ingestão concluída com sucesso.", status_code=200)
    except Exception as e:
        logging.error(f"ERRO INGESTÃO: {str(e)}", exc_info=True)
        return func.HttpResponse(f"Erro fatal: {str(e)}", status_code=500)

# ============================================================
# FUNCTION 2: Ingestão Search Terms Google (chamada pelo ADF - passo 1 paralelo)
# ============================================================
@app.route(route="ingestao_search_terms", auth_level=func.AuthLevel.FUNCTION)
def ingestao_search_terms(req: func.HttpRequest) -> func.HttpResponse:
    start = datetime.now()
    logging.info(f"==== INÍCIO INGESTÃO: {start.strftime('%Y-%m-%d %H:%M:%S')} ====")
    try:
        env = EnvConfig.load(["API_TOKEN_WINDSOR", "CONNECTION_STRING", "WINDSOR_ACCOUNTS","DATE_PRESET"])
        db = DatabaseService(env["CONNECTION_STRING"])

        date_preset     = env["DATE_PRESET"]#"last_30dT"
        select_accounts = ",".join([acc for acc in env["WINDSOR_ACCOUNTS"].split(",") if "facebook" not in acc.lower()])
        fields_ad       = "ad_id,clicks,conversions,date,impressions,search_term,search_term_match_type,spend"
        url_ad          = f"https://connectors.windsor.ai/all?api_key={env['API_TOKEN_WINDSOR']}&date_preset={date_preset}&fields={fields_ad}&select_accounts={select_accounts}"

        raw_ad = HTTPClient.get_json(url_ad)
        if not raw_ad: return func.HttpResponse("Falha na extração.", status_code=500)

        id_fields = ["date", "ad_id","search_term","search_term_match_type"]
        df_ad = DataUtils.normalize_json_to_df(raw_ad, id_fields=id_fields)
        if df_ad.empty: 
            return func.HttpResponse("DataFrame vazio.", status_code=204)
        else:
            logging.info(f"Tabela processada com shape: {df_ad.shape}")

        df_dups = df_ad[df_ad.duplicated(subset=id_fields, keep=False)]
        if not df_dups.empty:
            logging.warning(f"Registros com id_fields repetidos ({len(df_dups)} linhas):\n{df_dups[id_fields].to_string()}")
        else:
            logging.info("Nenhum id_field duplicado encontrado.")
        
        db.upsert(df_ad, "raw_ads.tb_search_terms_google",fast_executemany=True)

        update_etl_watermark(db, "ingestao_search_terms")

        duration = (datetime.now() - start).total_seconds()
        logging.info(f"==== INGESTÃO CONCLUÍDA EM {duration:.2f}s ====")
        return func.HttpResponse("Ingestão concluída com sucesso.", status_code=200)
    except Exception as e:
        logging.error(f"ERRO INGESTÃO: {str(e)}", exc_info=True)
        return func.HttpResponse(f"Erro fatal: {str(e)}", status_code=500)

# ============================================================
# FUNCTION 3: Ingestão  Status Ads (chamada pelo ADF - passo 1 paralelo)
# ============================================================
@app.route(route="ingestao_status_ads", auth_level=func.AuthLevel.FUNCTION)
def ingestao_status_ads(req: func.HttpRequest) -> func.HttpResponse:
    start = datetime.now()
    logging.info(f"==== INÍCIO INGESTÃO: {start.strftime('%Y-%m-%d %H:%M:%S')} ====")
    try:
        env = EnvConfig.load(["API_TOKEN_WINDSOR", "CONNECTION_STRING", "WINDSOR_ACCOUNTS","DATE_PRESET"])
        db = DatabaseService(env["CONNECTION_STRING"])

        date_preset     = env["DATE_PRESET"]
        select_accounts = env["WINDSOR_ACCOUNTS"]
        fields_ad       = "ad_id,campaign_id,campaign_status,datasource,date,effective_status,primary_status,status"
        url_ad          = f"https://connectors.windsor.ai/all?api_key={env['API_TOKEN_WINDSOR']}&date_preset={date_preset}&fields=ad_id,campaign_id,campaign_status,datasource,date,effective_status,primary_status,status&select_accounts=facebook__1339020186950947,facebook__4043818849277418,facebook__681613530269235,facebook__912106317752471,google_ads__444-086-0098,google_ads__564-202-0927,google_ads__564-713-3202"

        raw_ad = HTTPClient.get_json(url_ad)
        if not raw_ad: return func.HttpResponse("Falha na extração.", status_code=500)

        id_fields = ["ad_id","campaign_id","datasource"]
        df_ad = DataUtils.normalize_json_to_df(raw_ad, id_fields=id_fields)
        if df_ad.empty: 
            return func.HttpResponse("DataFrame vazio.", status_code=204)
        else:
            logging.info(f"Tabela processada com shape: {df_ad.shape}")

        # Manter apenas ultimo status
        df_ad['date'] = pd.to_datetime(df_ad['date'], errors='coerce')
        df_ad = df_ad.sort_values(by='date', ascending=False)
        df_ad = df_ad.drop_duplicates(subset=["id"], keep='first')
        df_ad = df_ad.drop(columns=['date'])

        # Log de id duplicado
        df_dups = df_ad[df_ad.duplicated(subset=id_fields, keep=False)]
        if not df_dups.empty:
            logging.warning(f"Registros com id_fields repetidos ({len(df_dups)} linhas):\n{df_dups[id_fields].to_string()}")
        else:
            logging.info("Nenhum id_field duplicado encontrado.")
        
        #logging.info (DataUtils.generate_sql_ddl(df_ad,"raw_ads.tb_status_ads"))

        db.upsert(df_ad, "raw_ads.tb_status_ads",fast_executemany=True)

        update_etl_watermark(db, "ingestao_status_ads")

        duration = (datetime.now() - start).total_seconds()
        logging.info(f"==== INGESTÃO CONCLUÍDA EM {duration:.2f}s ====")
        return func.HttpResponse("Ingestão concluída com sucesso.", status_code=200)
    except Exception as e:
        logging.error(f"ERRO INGESTÃO: {str(e)}", exc_info=True)
        return func.HttpResponse(f"Erro fatal: {str(e)}", status_code=500)


# ============================================================
# FUNCTION 4: Transformação dbt (chamada pelo ADF - passo 2)
# ============================================================
@app.route(route="transformacao_dbt", auth_level=func.AuthLevel.FUNCTION)
def transformacao_dbt(req: func.HttpRequest) -> func.HttpResponse:
    start = datetime.now()
    logging.info(f"==== INÍCIO TRANSFORMAÇÃO DBT: {start.strftime('%Y-%m-%d %H:%M:%S')} ====")

    original_cwd = os.getcwd()  # salva o cwd original

    try:
        env = EnvConfig.load(["CONNECTION_STRING"])
        db = DatabaseService(env["CONNECTION_STRING"])

        source_project = Path(__file__).parent / "dbt_project"

        run_root = Path("/tmp/dbt_run")
        project_tmp = run_root / "project"
        logs_tmp = run_root / "logs"
        target_tmp = run_root / "target"

        if run_root.exists():
            shutil.rmtree(run_root, ignore_errors=True)
        project_tmp.mkdir(parents=True, exist_ok=True)
        logs_tmp.mkdir(parents=True, exist_ok=True)
        target_tmp.mkdir(parents=True, exist_ok=True)

        shutil.copytree(source_project, project_tmp, dirs_exist_ok=True)

        os.environ["DBT_LOG_PATH"] = str(logs_tmp)
        os.environ["DBT_TARGET_PATH"] = str(target_tmp)
        os.environ["DBT_PACKAGES_INSTALL_PATH"] = str(run_root / "dbt_packages")

        # CRÍTICO: muda o cwd para /tmp antes de instanciar o dbtRunner
        os.chdir("/tmp")

        dbt = dbtRunner()
        args = [
            "build",
            "--project-dir", str(project_tmp),
            "--profiles-dir", str(project_tmp),
            "--log-path", str(logs_tmp),
            "--target-path", str(target_tmp),
        ]

        logging.info(f"DBT ARGS: {args}")
        result: dbtRunnerResult = dbt.invoke(args)

        # Log detalhado dos testes e modelos
        if result.result:
            for run_result in result.result:
                logging.info(f"DBT NODE: {run_result.node.name} | STATUS: {run_result.status} | TIME: {run_result.execution_time:.2f}s")

        if result.success:
            update_etl_watermark(db, "transformacao_dbt")
            duration = (datetime.now() - start).total_seconds()
            logging.info(f"==== TRANSFORMAÇÃO CONCLUÍDA EM {duration:.2f}s ====")
            return func.HttpResponse("Transformação dbt concluída com sucesso.", status_code=200)

        error_msg = str(result.exception) if result.exception else "Erro desconhecido no dbt"
        logging.error(f"dbt build falhou: {error_msg}")
        return func.HttpResponse(f"dbt build falhou: {error_msg}", status_code=500)

    except Exception as e:
        logging.error(f"ERRO FATAL DBT: {str(e)}", exc_info=True)
        return func.HttpResponse(f"Erro fatal: {str(e)}", status_code=500)

    finally:
        os.chdir(original_cwd)  # restaura o cwd original sempre