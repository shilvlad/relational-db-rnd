"""Train on a prior trace; evaluate on a disjoint seed without tuning on test."""
from advisor import balanced, minimax, recommend, weights, score, fanout, moved_pairs, cli_flags
from workload import trace


def evaluate(pairs, shards, clients, ops, seed, workload, writes, span, limit):
    train=list(trace(pairs,clients,ops,seed,workload,writes,0))
    test=list(trace(pairs,clients,ops,seed+100000,workload,writes,1))
    wt=weights(train,pairs,span,limit)
    we=weights(test,pairs,span,limit)
    old=balanced(pairs,shards)
    candidate=minimax(wt,shards)
    guarded, decision=recommend(wt,old)
    # Oracle is retrospective only, never a deployment candidate.
    plans={'balanced':old,'trained':candidate,'guarded':guarded,'oracle':minimax(we,shards)}
    return test, {name:{'cuts':cuts,'train':score(wt,cuts),'test':score(we,cuts),
                        'fanout':fanout(test,cuts,pairs,span),
                        'moved_fraction':moved_pairs(pairs,old,cuts)/pairs,
                        'cli_flags':cli_flags(cuts)} for name,cuts in plans.items()}, decision
