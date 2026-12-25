---------------------------- MODULE ArmReplay ----------------------------
EXTENDS FinalArm, Captured

VARIABLE idx
Response(r,blocked) ==
  [i \in DOMAIN Items |-> IF Items[i] \in blocked THEN 2 ELSE
        IF i \in Winners(r,blocked) THEN 1 ELSE 0]
Mixed == Response(Base,{30})
Replay == Drain(Settled,{30})
Expected ==
  << <<"seed",1,<<1,1>>,Shape(Base),Shape(Base),0>>,
     <<"abort",1,Mixed,Shape(Base),Shape(Base),0>>,
     <<"uncertain",1,Mixed,Shape(Settled),Shape(Base),0>>,
     <<"old",2,[i \in DOMAIN Items |-> 3],Shape(Base),Shape(Base),0>>,
     <<"compete",2,Response(Base,{8,18,19,30}),Shape(Base),Shape(Base),0>>,
     <<"commit",2,Mixed,Shape(Settled),Shape(Settled),0>>,
     <<"duplicate",2,Response(Settled,{30}),Shape(Replay),Shape(Replay),1>>,
     <<"rescan",2,<<>>,Shape(Replay),Shape(Replay),1>> >>
=============================================================================
