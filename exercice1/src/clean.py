"""Normalisation et décisions de qualité, sans dépendances externes."""
import csv
import hashlib
import io
import json
import re
import unicodedata
from collections import Counter, defaultdict
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from statistics import median

PRODUCTS = ['Maïs', 'Riz importé', 'Riz local', 'Sorgho', 'Mil', 'Haricot (niébé)',
            'Gari', 'Igname', 'Huile de palme', 'Tomate fraîche']
FIELDS = ('releve_id','date_releve','code_marche','produit','unite','prix','devise','enqueteur','date_saisie')

def norm(s):
    return ' '.join(''.join(c for c in unicodedata.normalize('NFKD', str(s or '').casefold())
                           if not unicodedata.combining(c)).split())

ALIASES = {norm(p): p for p in PRODUCTS}
ALIASES.update({norm(k): v for k, v in {
    'Maïs blanc':'Maïs', 'Petit mil':'Mil', 'Haricot':'Haricot (niébé)',
    'Haricot niébé':'Haricot (niébé)', 'Niébé':'Haricot (niébé)', 'Gari blanc':'Gari',
    'Ignames':'Igname','Huile palme':'Huile de palme','Tomate':'Tomate fraîche'}.items()})

def product(s):
    return ALIASES.get(norm(s))

def unit(s):
    return norm(s).replace(' ', '')

def market(s):
    return re.sub(r'\s+|-', '', str(s or '')).upper()

def read_csv_bytes(data):
    for enc in ('utf-8-sig', 'cp1252', 'iso-8859-1'):
        try:
            text = data.decode(enc)
            break
        except UnicodeDecodeError:
            continue
    dialect = csv.Sniffer().sniff(text[:8192], delimiters=',;\t|')
    reader = csv.DictReader(io.StringIO(text, newline=''), dialect=dialect, strict=True)
    return [{("__colonnes_supplementaires__" if k is None else k):v for k,v in row.items()} for row in reader]

def parse_date(s):
    s = str(s or '').strip()
    for f in ('%Y-%m-%d','%d/%m/%Y'):
        try: return datetime.strptime(s, f).date()
        except ValueError: pass
    m = re.fullmatch(r'(\d{1,2}) ([a-z.]+) (\d{4})', norm(s))
    months = {'janv':1,'fevr':2,'mars':3,'avr':4,'mai':5,'juin':6,'juil':7,'aout':8,
              'sept':9,'oct':10,'nov':11,'dec':12}
    if m:
        try: return date(int(m[3]), months[m[2].rstrip('.')], int(m[1]))
        except (ValueError, KeyError): pass
    raise ValueError('date_invalide')

def parse_price(s, currency):
    s = str(s or '').strip().upper()
    embedded = re.search(r'(F\s*CFA|FCFA|XOF|EUR)\s*$', s)
    c = re.sub(r'\s+', '', str(currency or '').upper())
    c = {'':'XOF','FCFA':'XOF','XOF':'XOF','EUR':'EUR'}.get(c)
    if embedded:
        e = re.sub(r'\s+', '', embedded.group(1))
        e = 'XOF' if e == 'FCFA' else e
        if currency and c != e: raise ValueError('devise_incoherente')
        c = e
        s = s[:embedded.start()]
    if c is None: raise ValueError('devise_inconnue')
    s = re.sub(r'\s+', '', s).replace(',', '.')
    try:
        if not re.fullmatch(r'[+-]?\d+(\.\d+)?', s): raise InvalidOperation()
        amount = Decimal(s)
        if not amount.is_finite() or amount <= 0: raise InvalidOperation()
    except InvalidOperation: raise ValueError('prix_invalide')
    return amount * (Decimal('655.957') if c == 'EUR' else 1)

def signature(row):
    return hashlib.sha256(json.dumps(row, ensure_ascii=False, sort_keys=True).encode()).hexdigest()

def references(path):
    markets = read_csv_bytes((path/'marches_ref.csv').read_bytes())
    factors = read_csv_bytes((path/'unites_conversion.csv').read_bytes())
    return {market(r['code_marche']):r for r in markets}, {(r['produit'],unit(r['unite'])):(Decimal(r['quantite_equivalente']),r['unite_reference'],r['unite']) for r in factors}

def normalize(row, markets, factors, cutoff):
    if "__colonnes_supplementaires__" in row or any(k not in row or row[k] is None for k in FIELDS): raise ValueError('structure_invalide')
    if not row['releve_id'] or not row['releve_id'].strip(): raise ValueError('id_absent')
    dt = parse_date(row['date_releve'])
    if dt > cutoff: raise ValueError('date_future')
    try: saisie = datetime.fromisoformat(row['date_saisie'])
    except (ValueError, TypeError): raise ValueError('date_saisie_invalide')
    m = markets.get(market(row['code_marche']))
    if not m: raise ValueError('marche_inconnu')
    p = product(row['produit'])
    if not p: raise ValueError('produit_hors_perimetre')
    rule = factors.get((p,unit(row['unite'])))
    if not rule and p != 'Huile de palme': rule = factors.get(('*',unit(row['unite'])))
    if not rule: raise ValueError('unite_non_convertible')
    q, ref, _ = rule
    val = (parse_price(row['prix'],row['devise'])/q).quantize(Decimal('0.000001'))
    if val <= 0: raise ValueError('prix_invalide')
    return dict(releve_id=row['releve_id'].strip(),date_releve=dt,code_marche=m['code_marche'],
                produit=p,unite_reference=ref,prix_reference=val,enqueteur=row['enqueteur'] or None,
                date_saisie=saisie,annee=dt.year,mois=dt.month,semaine_iso=dt.isocalendar().week,
                region=m['region'])

def process(rows, current, known, markets, factors, cutoff):
    """Retourne le plan de chargement, sans modifier la base ni les entrées.
    current = dictionnaire de versions déjà acceptées ; known = signatures précédentes.
    """
    result = []
    candidates = []
    seen = set(known)
    for n, row in enumerate(rows, 2):
        sig = signature(row)
        item = dict(ligne=n, brut=row, signature=sig, statut=None, motif=None, data=None)
        result.append(item)
        if sig in seen:
            item['statut'] = 'doublon'
            continue
        seen.add(sig)
        try: item['data'] = normalize(row,markets,factors,cutoff)
        except ValueError as e: item.update(statut='rejete',motif=str(e)); continue
        candidates.append(item)
    # Une observation par identifiant dans la référence médiane ; les versions récentes priment.
    provisional = dict(current)
    for it in candidates:
        r = it['data']; old = provisional.get(r['releve_id'])
        if not old or r['date_saisie'] > old['date_saisie']: provisional[r['releve_id']] = r
    groups = defaultdict(list)
    for r in provisional.values(): groups[(r['annee'],r['mois'],r['produit'])].append(r['prix_reference'])
    for it in candidates:
        r = it['data']; k=(r['annee'],r['mois'],r['produit'])
        if k not in groups: groups[k]=[x['data']['prix_reference'] for x in candidates if (x['data']['annee'],x['data']['mois'],x['data']['produit'])==k]
    med = {k:median(v) for k,v in groups.items()}
    state = dict(current)
    for it in candidates:
        r = it['data']; base = med[(r['annee'],r['mois'],r['produit'])]
        if r['prix_reference'] > 5*base or r['prix_reference'] < base/5:
            it.update(statut='rejete',motif='prix_aberrant')
            continue
        old = state.get(r['releve_id'])
        if not old: it['statut'] = 'insere'
        elif r['date_saisie'] > old['date_saisie']: it['statut'] = 'maj'
        else: it['statut'] = 'obsolete'
        if it['statut'] in ('insere','maj'): state[r['releve_id']] = r
    counts = Counter(it['statut'] for it in result)
    reasons = Counter(it['motif'] for it in result if it['motif'])
    return result, state, seen, counts, reasons
