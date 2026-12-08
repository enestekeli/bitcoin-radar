"""Long/flat taker execution geometry, using the simulator's actual fee/slip convention."""
from math import isfinite

def geometry(ask,bid,distance,reward,fee_bps=10,slippage_bps=5,min_multiple=4):
    nums=(ask,bid,distance,reward,fee_bps,slippage_bps,min_multiple)
    if not all(type(x) in (int,float) and isfinite(x) for x in nums) or not (0<bid<=ask and 0<distance<ask and 0<reward<=20 and 0<=fee_bps<=100 and 0<=slippage_bps<=100 and 0<=min_multiple<=20):
        raise ValueError('invalid cost inputs')
    fee=fee_bps/10000;slip=slippage_bps/10000
    entry=ask*(1+slip);cost=entry*(1+fee)
    flat_proceeds=bid*(1-slip)*(1-fee)
    friction=max(0.,cost-flat_proceeds)
    gross_target=distance*reward
    target=entry+gross_target;stop=entry-distance
    target_net=target*(1-slip)*(1-fee)-cost
    stop_loss=cost-stop*(1-slip)*(1-fee)
    ratio=gross_target/friction if friction else None
    return dict(entry=entry,stop=stop,target=target,round_trip_cost_bps=friction/cost*10000,
                gross_target_bps=gross_target/cost*10000,target_to_cost=ratio,
                target_net_bps=target_net/cost*10000,stop_loss_bps=stop_loss/cost*10000,
                net_reward_risk=target_net/stop_loss,break_even_win_rate=stop_loss/(stop_loss+target_net) if target_net>0 else None,
                eligible=target_net>0 and (friction==0 or gross_target>=min_multiple*friction),
                fee_bps=fee_bps,slippage_bps=slippage_bps,min_multiple=min_multiple,
                scope='Taker assumptions; observed spread for live quotes, no historical spread if ask=bid. Target/stop geometry uses actual modeled entry fill. Flat round-trip friction is an estimate, not a guaranteed cost or edge.')
