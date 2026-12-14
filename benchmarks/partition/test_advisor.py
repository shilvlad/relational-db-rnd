import itertools
import random
import unittest
from advisor import balanced, minimax, loads, weights, fanout, recommend, moved_pairs
from workload import trace, interval


class AdvisorTests(unittest.TestCase):
    def test_exact_optimum(self):
        rng = random.Random(12)
        for n in range(1,9):
            for k in range(1,n+1):
                for _ in range(30):
                    w = [rng.randrange(8) for _ in range(n)]
                    cuts = minimax(w,k)
                    optimum = min(max(loads(w,c)) for c in itertools.combinations(range(1,n),k-1))
                    self.assertEqual(len(cuts),k-1)
                    self.assertEqual(max(loads(w,cuts)),optimum)
    def test_zero_and_singleton(self):
        self.assertEqual(max(loads([0]*16,minimax([0]*16,8))),0)
        w = [1000]+[1]*15
        self.assertEqual(max(loads(w,minimax(w,8))),1000)
    def test_weights(self):
        rows = list(trace(64,3,100,12,"moving",20,1))
        expected = [0]*64
        for _,i,p,w in rows:
            expected[p] += 1+4*w
            if not w:
                lo,hi = interval(p,64,16,4,i)
                for j in range(lo,hi): expected[j] += 1
        self.assertEqual(weights(rows,64,16,4),expected)
    def test_guardrails(self):
        w = [100]*8+[1]*56
        old = balanced(64,4)
        plan, info = recommend(w,old,0,0)
        self.assertEqual(plan,old)
        self.assertEqual(info['reason'],'movement_budget')
        self.assertEqual(moved_pairs(64,old,old),0)
        self.assertEqual(recommend([1]*64,old)[0],old)
    def test_half_open(self):
        self.assertEqual(fanout([(0,0,0,0)],[8,16],32,8),1)
        self.assertEqual(fanout([(0,0,7,0)],[8,16],32,8),2)
        self.assertEqual(fanout([(0,0,8,0)],[8,16],32,8),1)
    def test_trace(self):
        a=list(trace(64,2,1000,1,'moving',20,0))
        b=list(trace(64,2,1000,1,'moving',20,1))
        self.assertEqual(a,list(trace(64,2,1000,1,'moving',20,0)))
        self.assertGreater(sum(p<8 for _,_,p,_ in a),1700)
        self.assertGreater(sum(p>=56 for _,_,p,_ in b),1700)


if __name__ == '__main__': unittest.main()
