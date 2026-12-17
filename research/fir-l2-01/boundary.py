"""Snapshot QA: never changes the execution stream or 0.5% tolerance."""
def recon(v,a):
    return v is not None and a is not None and abs(v-1)<=.005 and abs(a-1)<=.005

def mode(full_v,full_a,strict_v,strict_a,last,after_count,equal_count):
    if recon(full_v,full_a):return 'FULL_DAY'
    if last==54000000 and after_count==0 and equal_count>0 and recon(strict_v,strict_a):
        return 'SNAPSHOT_STRICT_PREFIX'
    return 'FAIL'

if __name__=='__main__':
    assert mode(1.,1.,.98,.98,54000000,0,54)=='FULL_DAY'
    assert mode(1.03,1.03,1.,1.,54000000,0,54)=='SNAPSHOT_STRICT_PREFIX'
    assert mode(1.03,1.03,1.,1.,54000000,1,54)=='FAIL'
    assert mode(1.03,1.03,1.,1.,53999999,0,54)=='FAIL'
    assert mode(1.03,1.03,.98,1.,54000000,0,54)=='FAIL'
    assert mode(1.03,1.03,1.,1.,54000000,0,0)=='FAIL'
    print('BOUNDARY_TEST_PASS')
