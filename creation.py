import os
import pandas as pd
import random
from datetime import datetime, timedelta
from faker import Faker

fake = Faker()
os.makedirs('orange_data_lake/raw', exist_ok=True)

CA_ANNUEL_CIBLE = 12000000000  
CA_MENSUEL_CIBLE = CA_ANNUEL_CIBLE // 12  
NB_AGENCES = 50
VENDEURS_PAR_AGENCE = 5
NB_VENDEURS_TOTAL = NB_AGENCES * VENDEURS_PAR_AGENCE 

OBJ_PAR_AGENCE = CA_MENSUEL_CIBLE // NB_AGENCES 
OBJ_PAR_VENDEUR = OBJ_PAR_AGENCE // VENDEURS_PAR_AGENCE 


agences = [f"Agence_{i:03d}" for i in range(1, NB_AGENCES + 1)]
regions = ['Nord', 'Sud', 'Est', 'Ouest', 'Centre', 'Littoral', 'Adamaoua', 'Sud-Ouest', 'Nord-Ouest', 'Extrême-Nord']
produits_dict = {'Fibre': 25000, 'Mobile': 10000, 'Smartphone': 150000, 'OM': 500}

# GÉNÉRATION DU RÉFÉRENTIEL 
vendeurs_list = []
compteur = 1
for agence in agences:
    region_agence = random.choice(regions)
    for _ in range(VENDEURS_PAR_AGENCE):
        vendeurs_list.append({
            "com_id": f"VEND_{compteur:03d}",
            "nom_commercial": fake.name(),
            "agence_rattachement": agence,
            "region": region_agence,
            "objectif_vendeur_mensuel": OBJ_PAR_VENDEUR
        })
        compteur += 1
df_ref = pd.DataFrame(vendeurs_list)
df_ref.to_csv('orange_data_lake/referentiel_commerciaux.csv', index=False)

# LOGIQUE CALENDRIER
dates_janvier = []
start_date = datetime(2026, 1, 1)
for i in range(31):
    current_day = start_date + timedelta(days=i)
    # 6 est le dimanche en Python avec weekday()
    if current_day.weekday() != 6: 
        dates_janvier.append(current_day.strftime('%Y-%m-%d'))

# GÉNÉRATION DES VENTES PAR AGENCE 
for agence in agences:
    fmt = random.choice(['csv', 'json', 'parquet'])
    vendeurs_de_l_agence = df_ref[df_ref['agence_rattachement'] == agence]['com_id'].tolist()
    schema_type = random.choice(['type_A', 'type_B'])
    data = []
    
    for date in dates_janvier:
        for v_id in vendeurs_de_l_agence:
            
            if random.random() < 0.80: 
                for _ in range(random.randint(2, 8)):
                    prod = random.choice(list(produits_dict.keys()))
                    montant = int(produits_dict[prod] * random.uniform(0.9, 1.2))
                    
                    row = {
                        "item_vendu": prod,
                        "agence": agence,
                        "statut_paiement": "Complete",
                        "vendeur_id": v_id
                    }
                    
                    if schema_type == 'type_A':
                        row.update({"id_trans": fake.uuid4(), "date_v": date, "mnt": montant})
                    else:
                        row.update({"transaction_id": fake.uuid4(), "sale_date": date, "amount": montant})
                    data.append(row)
    
    df_temp = pd.DataFrame(data)
    path = f'orange_data_lake/raw/{agence}.{fmt}'
    if fmt == 'csv': df_temp.to_csv(path, index=False)
    elif fmt == 'json': df_temp.to_json(path, orient='records')
    else: df_temp.to_parquet(path)
    

print(f" Total Vendeurs : {NB_VENDEURS_TOTAL}")
print(f" Objectif Individuel : {OBJ_PAR_VENDEUR:,} FCFA")