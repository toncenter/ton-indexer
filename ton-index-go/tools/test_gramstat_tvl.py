import datetime as dt
from fractions import Fraction
import unittest

import gramstat_tvl as tvl


class TVLTests(unittest.TestCase):
    def test_native_is_a_subset_and_unpriced_is_not_zero(self):
        states = {'both': ('stonfi', ('', tvl.USDT), (10**23+1, 3)),
                  'one': ('stonfi', ('j','x'), (1, 7)),
                  'none': ('dedust', ('unknown','x'), (4,5)),
                  'zero_side': ('dedust', ('','x'), (20,0))}
        states={k:tvl.Pool(*s) for k,s in states.items()}
        counts, _ = tvl.value_pools(states, {'j':Fraction(5,2), tvl.USDT:Fraction(5,2)})
        self.assertEqual(dict(counts['stonfi']), {'full':1,'full_nano':10**23+9,
                         'partial':1,'partial_nano':3,'native_nano':10**23+1})
        self.assertEqual(counts['dedust']['none'],1)
        self.assertEqual(counts['dedust']['full'],1)
        row = tvl.projection(dt.date(2026,11,22),123,counts)
        self.assertEqual(row['amount_nanoton'],str(10**23+32))
        self.assertEqual(row['is_partial'],1)
        counts,_ = tvl.value_pools({'a':states['none']},{})
        self.assertIsNone(tvl.projection(dt.date(2026,11,22),123,counts)['amount_nanoton'])

    def test_one_core_is_doubled_once_even_with_a_noncore_quote(self):
        states={'a':('stonfi',('','ABC'),(100,500)), 'b':('dedust',('XYZ',tvl.USDT),(80,50))}
        for quotes in ({tvl.USDT:Fraction(3,2)}, {tvl.USDT:Fraction(3,2),'ABC':Fraction(12)}):
            counts,_=tvl.value_pools({k:tvl.Pool(*s) for k,s in states.items()},quotes)
            self.assertEqual((counts['stonfi']['estimated_nano'],counts['stonfi']['native_nano']),(200,100))
            row=tvl.projection(dt.date(2026,11,24),10,counts)
            self.assertEqual((row['amount_nanoton'],row['is_partial'],row['value']),('350',0,2))
            self.assertEqual(row['breakdown']['dedust:estimated'],1)

    def test_missing_core_price_cannot_double_the_noncore_or_an_empty_balance(self):
        states={'a':('stonfi',(tvl.USDT,'ABC'),(50,4)), 'b':('stonfi',('ABC',''),(0,100)),
                'c':('stonfi',('XYZ',tvl.USDT),(5,20)), 'd':('dedust',('X','Y'),(3,5))}
        counts,_=tvl.value_pools({k:tvl.Pool(*s) for k,s in states.items()},{'ABC':Fraction(2),'X':Fraction(3),'Y':Fraction(1)})
        self.assertEqual((counts['stonfi']['partial_nano'],counts['stonfi']['full_nano'],counts['stonfi']['none']),(8,100,1))
        self.assertEqual(counts['dedust']['full_nano'],14)
        self.assertEqual(tvl.projection(dt.date(2026,11,24),10,counts)['amount_nanoton'],'122')

    def test_increment_retires_pools_but_preserves_idle_reserves(self):
        class DB:
            def execute(self, query, params):
                if 'pool_daily' in query:
                    return [('old',(2<<16, True, 1,2)),('new',(3<<16,False,4,5))]
                return [('old',('stonfi','x','y',True,1,2,2<<16,False,0)),('new',('dedust','','y',False,4,5,3<<16,True,0))]
        states={'old':('stonfi',('x','y'),(1,2)), 'idle':('dedust',('','b'),(5,6))}
        self.assertEqual(tvl.advance(DB(),dt.date(2026,11,22),states,1),3)
        self.assertEqual(set(states),{'idle','new'})
        self.assertEqual(states['idle'][2],(5,6))
        self.assertTrue(states['new'].weighted)

    def test_weighted_requires_separate_recent_deep_market(self):
        target=tvl.Pool('stonfi',('','X'),(100,600),True)
        witness=tvl.Pool('dedust',('X',tvl.USDT),(400,50),False,100)
        prices={'X':Fraction(1,2),tvl.USDT:Fraction(4)}
        def valued(w, multi={'X'}):
            ss={'target':target,'support':w}
            counts,_=tvl.value_pools(ss,prices,support=tvl.support_at(ss,prices,multi,1000))
            c=counts['stonfi'];return c['weighted_full'],c['full_nano'],c['estimated_nano']
        self.assertEqual(valued(witness),(1,400,0))
        for bad in (witness._replace(weighted=True),witness._replace(witness_time=99),
                    witness._replace(witness_time=1000),witness._replace(reserves=(40,5)),
                    witness._replace(reserves=(400,48))):
            self.assertEqual(valued(bad),(0,0,200))
        self.assertEqual(valued(witness,set()),(0,0,200))


if __name__ == '__main__':
    unittest.main()
