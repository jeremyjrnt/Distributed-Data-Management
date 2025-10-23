
from mrjob.job import MRJob
from mrjob.step import MRStep
import csv
import sys



def split_properley (line):

  title = None
  genres = None
  indices = [0]

  if "\"" in line: # Means we have multiple entries (commas) in at least one field

      # Find the indices of all apostrophes in this line:
      indices = [index for index in range(len(line)) if line.startswith('\"', index)]

      # Only 'title' contains commas
      if indices[0] == 0 and len(indices) == 2: # Hint: Does this fit our current schema?
          title = line[indices[0]+1 : indices[1]]

      elif len(indices)==2: # Only 'genre' contain commas
          genres = line[ indices[0]+1 : indices[1] ]

      else: # Both contain commas
          title = line[indices[0]+1 : indices[1]]
          genres = line[ indices[2]+1 : indices[3] ]

  # Take the rest of the line after the last apostrophe:
  line_after = line[indices[-1]:].split(',')

  # Extract the remaining fields:
  date = line_after[-3]
  hour = int(line_after[-2])//10000

  if genres == None: # We only have one genre
      genres = line_after[-4]

  if title == None:
      title = line.split(',')[0] # Hint: Does this fit our current schema?

  genres = genres.split(',')
  return title, genres, date, hour

class PrimeTimeProgram(MRJob):

  def mapper_init(self):
      self.first_row = True

  def mapper(self, _, line):
      if self.first_row:
          self.first_row = False
          return


      title, genres, date, hour = split_properley(line)
      if 7<=int(hour)<9:
        in_genre = False
        for genre in genres:
          if genre in ['Sitcom', 'Talk', 'Politics', 'Spanish', 'Community', 'Martial arts']:
            in_genre = True
            break
        if in_genre:
          in_title = False
          for letter in title:
            if letter.lower() in ['j','q','z']:
              in_title = True
              break
          if in_title:
            yield (title,date,genres),1


 

  def reducer(self, key, values):
      title,date,genres = key
      yield ((title,genres), 1)


  def reducer_count_dates(self, key, values):
      title,genres = key
      yield ((title,", ".join(genres)),(sum(values),len(genres)))

  def reducer_find_max(self, key, values):
      for value in values:
          current_sum = value[0] + value[1]
      yield None, (key,current_sum)
  def reducer_find_max_final(self, _, values):
      max_sum = -1
      max_title = None
      for title, current_sum in values:
          if current_sum > max_sum:
              max_sum = current_sum
              max_title = title
      yield max_title, max_sum 

  def steps(self):
      return [
          MRStep(mapper_init=self.mapper_init,
                  mapper=self.mapper,
                  reducer=self.reducer),
          MRStep(reducer=self.reducer_count_dates),
          MRStep(reducer=self.reducer_find_max),
          MRStep(reducer=self.reducer_find_max_final)
      ]
if __name__ == '__main__':
    PrimeTimeProgram.run()
