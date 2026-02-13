from src.api.api_collector import APICollector

append_tables = ['crm_deal_stage_history', 'crm_deal_product_row']
replace_tables = ['crm_deal', 'crm_company', 'user', 'crm_stages', 'crm_product', 'crm_deal_uf']

all_tables = append_tables + replace_tables

api = APICollector()

for table in all_tables:

    table_name = f'raw_{table}'

    data = api.extract_data(table)
    data = api.transform_data(data)
    
    if table in append_tables:
        api.load_data(data, table_name)
    else:
        api.load_data(data, table_name)