from mrjob.job import MRJob
from mrjob.step import MRStep
import csv

class PrimeTimeProgramViewCount(MRJob):

    def mapper_init(self):
        self.first_row = True

    def mapper(self, _, line):
        if self.first_row:
            self.first_row = False
            return
        
        fields = list(csv.reader([line]))[0] 
        mso_code, device_id, event_date, event_time, station_num, prog_code = fields
        
        station_num = int(station_num)
        
        event_hour = int(event_time[:2])
        event_minute = int(event_time[2:4])
        event_second = int(event_time[4:6])
        
        if station_num % 2 == 0:
            if 20 <= event_hour < 23:
                yield prog_code, 1  

    def combiner(self, key, values):
        yield key, sum(values)

    def reducer(self, key, values):
        yield None, (sum(values), key)
    
    def reducer_find_max(self, _, values):
        yield max(values)

    def steps(self):
        return [
            MRStep(mapper_init=self.mapper_init,
                   mapper=self.mapper,
                   combiner=self.combiner,
                   reducer=self.reducer),
            MRStep(reducer=self.reducer_find_max)
        ]

if __name__ == '__main__':
    PrimeTimeProgramViewCount.run()
