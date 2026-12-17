from datetime import date
from decimal import Decimal
import unittest
from clean import parse_date, parse_price, product, unit, market

class CleaningTests(unittest.TestCase):
    def test_dates(self):
        self.assertEqual(parse_date('6 nov. 2026'), date(2026,11,6))
        self.assertEqual(parse_date('01/12/2026'), date(2026,12,1))
        self.assertEqual(parse_date('2026-12-01'), date(2026,12,1))
        with self.assertRaises(ValueError): parse_date('31/11/2026')
    def test_numbers(self):
        self.assertEqual(parse_price('1 200,50 FCFA','XOF'), Decimal('1200.50'))
        self.assertEqual(parse_price('1,5','EUR'), Decimal('983.9355'))
        with self.assertRaises(ValueError): parse_price('0','XOF')
    def test_normalization(self):
        self.assertEqual(product('  Maïs blanc '), 'Maïs')
        self.assertEqual(product('haricot niebe'), 'Haricot (niébé)')
        self.assertIsNone(product('Soja'))
        self.assertEqual(unit(' SAC50KG '), unit('sac 50 kg'))
        self.assertEqual(market(' lom03 '), market('LOM-03'))
